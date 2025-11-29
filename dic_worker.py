import asyncio
import json
import logging
import pickle
import tempfile
import os
import io
from typing import Optional, Dict, Any
from concurrent.futures import ThreadPoolExecutor

import aio_pika
from aio_pika import Message
from aio_pika.abc import AbstractIncomingMessage
import numpy as np
from PIL import Image

# === Импорт µDIC ===
try:
    import muDIC as dic
    MUDIC_AVAILABLE = True
except ImportError:
    MUDIC_AVAILABLE = False
    logging.warning("µDIC not installed.")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

WORKER_THREADS = 4
executor = ThreadPoolExecutor(max_workers=WORKER_THREADS)


async def wait_for_connection(amqp_url: str, max_retries: int = 10, retry_delay: int = 2):
    """Подключение с retry логикой"""
    for attempt in range(max_retries):
        try:
            connection = await aio_pika.connect_robust(amqp_url)
            logger.info(f"✅ Connected to RabbitMQ on attempt {attempt + 1}")
            return connection
        except Exception as e:
            if attempt < max_retries - 1:
                logger.warning(f"⚠️ Connection failed (attempt {attempt + 1}/{max_retries}): {e}")
                await asyncio.sleep(retry_delay)
            else:
                logger.error(f"❌ Failed to connect to RabbitMQ after {max_retries} attempts")
                raise


def run_dic_analysis(
    session_id: str,
    ref_bytes: bytes,
    def_bytes_list: list,
    deg_e: int,
    deg_n: int,
    type_curve: str
) -> Dict[str, Any]:
    """
    Выполняет анализ µDIC в отдельном потоке
    Возвращает словарь с результатами
    """
    if not MUDIC_AVAILABLE:
        raise ImportError("µDIC library is missing")

    results = {
        "session_id": session_id,
        "status": "processing",
        "images": {},
        "metadata": {},
        "error": None
    }

    with tempfile.TemporaryDirectory() as temp_dir:
        try:
            logger.info(f"[{session_id}] Created temp dir: {temp_dir}")

            # 1. Сохраняем Reference Image
            ref_path = os.path.join(temp_dir, "img_0000.png")
            Image.open(io.BytesIO(ref_bytes)).save(ref_path)

            # 2. Сохраняем Deformed Images
            for i, b in enumerate(def_bytes_list):
                file_path = os.path.join(temp_dir, f"img_{i + 1:04d}.png")
                Image.open(io.BytesIO(b)).save(file_path)

            ref_img = np.array(Image.open(io.BytesIO(ref_bytes)).convert('L'))
            h, w = ref_img.shape

            logger.info(f"[{session_id}] Image size: {h}x{w}")

            if h < 100 or w < 100:
                raise ValueError(f"Images are too small for analysis (min 100x100, got {h}x{w})")

            # 3. Загружаем изображения
            logger.info(f"[{session_id}] Loading images...")
            images, len_images = dic.IO.image_stack_from_folder(temp_dir, file_type='.png')
            logger.info(f"[{session_id}] Loaded {len(images)} images")

            # Автоматическое уменьшение степеней для маленьких изображений
            adjusted_deg_e = min(deg_e, 2)
            adjusted_deg_n = min(deg_n, 2)

            logger.info(f"[{session_id}] Using deg_e={adjusted_deg_e}, deg_n={adjusted_deg_n}")

            mesher = dic.Mesher(deg_e=adjusted_deg_e, deg_n=adjusted_deg_n, type=type_curve, GUI=False)

            # 4. Генерация сетки
            logger.info(f"[{session_id}] Generating mesh...")
            mesh = mesher.mesh(images, GUI=False)

            settings = dic.DICInput(mesh, images)
            settings.max_nr_im = len_images
            settings.maxit = 1000
            settings.tol = 1.e-7
            settings.pad = 0
            settings.interpolation_order = 4
            settings.ref_update = None

            # 5. Запуск анализа
            logger.info(f"[{session_id}] Running DIC analysis...")
            dic_job = dic.DICAnalysis(settings)
            dic_results = dic_job.run()

            fields = dic.post.viz.Fields(dic_results, upscale=10)
            viz = dic.Visualizer(fields, images=images)

            # Используем последний валидный кадр
            last_frame = len_images - 1
            logger.info(f"[{session_id}] Using frame {last_frame} (last valid frame)")

            # 6. Генерируем изображения
            logger.info(f"[{session_id}] Generating visualization images...")

            image_configs = [
                ("displacement_y", "displacement", (1, 1)),
                ("displacement_x", "displacement", (0, 0)),
                ("deformationgradient_x", "deformationgradient", (0, 0)),
                ("deformationgradient_y", "deformationgradient", (1, 1)),
                ("deformationgradient_xy", "deformationgradient", (1, 0)),
            ]

            for img_name, field, component in image_configs:
                try:
                    img_bytes = viz.show(
                        field=field,
                        component=component,
                        frame=last_frame,
                        web=True
                    )
                    results["images"][img_name] = img_bytes
                    logger.info(f"[{session_id}] ✓ {img_name} generated")
                except Exception as e:
                    logger.warning(f"[{session_id}] Failed to generate {img_name}: {e}")

            if not results["images"]:
                raise RuntimeError("Failed to generate any visualization images")

            # 7. Сохраняем метаданные
            results["metadata"] = {
                "frame_count": len_images,
                "last_frame": last_frame,
                "deg_e": adjusted_deg_e,
                "deg_n": adjusted_deg_n,
                "type_curve": type_curve,
                "image_size": f"{h}x{w}",
                "generated_images": list(results["images"].keys())
            }

            results["status"] = "completed"
            logger.info(f"[{session_id}] Analysis completed successfully")

        except Exception as e:
            logger.exception(f"[{session_id}] Analysis failed")
            results["status"] = "failed"
            results["error"] = str(e)

    return results


class DICService:
    """
    RabbitMQ Consumer для µDIC обработки
    Получает задачи из очереди, обрабатывает изображения и возвращает результаты
    """

    def __init__(
        self,
        amqp_url: str,
        queue_name: str = "DIC_solver",
        max_retries: int = 10,
        retry_delay: int = 2
    ):
        self.amqp_url = amqp_url
        self.queue_name = queue_name
        self.max_retries = max_retries
        self.retry_delay = retry_delay

        self.connection: Optional[aio_pika.RobustConnection] = None
        self.channel: Optional[aio_pika.Channel] = None
        self.input_queue: Optional[aio_pika.Queue] = None

    async def connect(self):
        """Подключение к RabbitMQ"""
        self.connection = await wait_for_connection(self.amqp_url, self.max_retries, self.retry_delay)
        self.channel = await self.connection.channel()
        self.input_queue = await self.channel.declare_queue(self.queue_name, durable=True)
        
        logger.info(f"✅ Connected to RabbitMQ and subscribed to queue: {self.queue_name}")

    async def start_consuming(self):
        """Начать слушать очередь"""
        logger.info(f"🔄 Starting to consume messages from {self.queue_name}...")
        await self.input_queue.consume(self.process_message)

    async def process_message(self, message: AbstractIncomingMessage):
        """Обработка входящего сообщения с RPC паттерном"""
        async with message.process():
            try:
                logger.info(f"📥 Received message with correlation_id: {message.correlation_id}")

                # Парсим входные данные
                data = json.loads(message.body)


                ref_bytes = pickle.loads(bytes.fromhex(data.get("reference", "")))
                def_bytes_list = [
                    pickle.loads(bytes.fromhex(img_hex))
                    for img_hex in data.get("deformed", [])
                ]
                deg_e = data.get("deg_e", 3)
                deg_n = data.get("deg_n", 3)
                type_curve = data.get("type_curve", "q4")

                logger.info(
                    f"[{message.correlation_id}] Processing: {len(def_bytes_list)} deformed images, "
                    f"deg_e={deg_e}, deg_n={deg_n}, type={type_curve}"
                )

                # Выполняем анализ в отдельном потоке
                loop = asyncio.get_event_loop()
                analysis_results = await loop.run_in_executor(
                    executor,
                    run_dic_analysis,
                    message.correlation_id,
                    ref_bytes,
                    def_bytes_list,
                    deg_e,
                    deg_n,
                    type_curve
                )

                # Подготавливаем ответ
                response_data = {
                    "session_id": analysis_results["session_id"],
                    "status": analysis_results["status"],
                    "metadata": analysis_results["metadata"],
                    "error": analysis_results["error"],
                    # Конвертируем изображения в hex для JSON сериализации
                    "images": {
                        img_name: img_bytes.hex()
                        for img_name, img_bytes in analysis_results["images"].items()
                    }
                }

                # Отправляем ответ обратно
                if message.reply_to:
                    response_body = json.dumps(response_data).encode()

                    await self.channel.default_exchange.publish(
                        Message(
                            body=response_body,
                            correlation_id=message.correlation_id
                        ),
                        routing_key=message.reply_to,
                        mandatory=True
                    )

                    logger.info(
                        f"📤 Sent response to {message.reply_to} "
                        f"(status: {analysis_results['status']}, "
                        f"images: {len(analysis_results['images'])})"
                    )
                else:
                    logger.warning(f"⚠️ No reply_to field in message; skipping response")

            except json.JSONDecodeError as e:
                logger.error(f"❌ Failed to parse JSON: {e}")
                await self._send_error_response(message, f"JSON parsing error: {str(e)}")
            except KeyError as e:
                logger.error(f"❌ Missing required field: {e}")
                await self._send_error_response(message, f"Missing field: {str(e)}")
            except Exception as e:
                logger.exception("❌ Error processing message")
                await self._send_error_response(message, f"Processing error: {str(e)}")

    async def _send_error_response(self, message: AbstractIncomingMessage, error: str):
        """Отправить ошибку обратно"""
        if message.reply_to:
            response_data = {
                "status": "failed",
                "error": error,
                "session_id": None
            }
            await self.channel.default_exchange.publish(
                Message(
                    body=json.dumps(response_data).encode(),
                    correlation_id=message.correlation_id
                ),
                routing_key=message.reply_to,
                mandatory=True
            )
            logger.info(f"📤 Sent error response to {message.reply_to}")

    async def close(self):
        """Закрыть соединение"""
        if self.connection:
            await self.connection.close()
            logger.info("🔌 Connection to RabbitMQ closed")


async def main():
    """Главная функция"""
    amqp_url = "amqp://guest:guest@host.docker.internal:5672/"
    queue_name = "DIC_solver"

    service = DICService(amqp_url, queue_name)

    try:
        await service.connect()
        await service.start_consuming()
        # Блокируем основной поток
        await asyncio.Event().wait()
    except KeyboardInterrupt:
        logger.info("🛑 Shutting down...")
    except Exception as e:
        logger.error(f"❌ Fatal error: {e}")
    finally:
        await service.close()


if __name__ == "__main__":
    asyncio.run(main())
