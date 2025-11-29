import asyncio
import io
import logging
import os
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import List, Dict, Optional
from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np
from PIL import Image
from fastapi import FastAPI, UploadFile, File, HTTPException, Query
from fastapi.responses import JSONResponse, StreamingResponse

# === Импорт µDIC ===
try:
    import muDIC as dic

    MUDIC_AVAILABLE = True
except ImportError:
    MUDIC_AVAILABLE = False
    logging.warning("µDIC not installed.")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="µDIC Time-Series Analysis")

WORKER_THREADS = 2
executor = ThreadPoolExecutor(max_workers=WORKER_THREADS)


# ===== СЕССИЯ ХРАНИЛИЩЕ =====
@dataclass
class AnalysisSession:
    """Объект для хранения результатов анализа конкретного юзера"""
    session_id: str
    status: str  # "processing", "completed", "failed"
    created_at: datetime
    completed_at: Optional[datetime] = None
    error: Optional[str] = None
    images: Dict[str, bytes] = None  # {"displacement_y": b'...', ...}
    metadata: Dict = None  # параметры анализа

    def __post_init__(self):
        if self.images is None:
            self.images = {}
        if self.metadata is None:
            self.metadata = {}


# Хранилище активных сессий (в продакшене используй Redis)
sessions_store: Dict[str, AnalysisSession] = {}
SESSION_TIMEOUT = 3600  # 1 час в секундах


def cleanup_expired_sessions():
    """Удаляет истекшие сессии"""
    now = datetime.now()
    expired = [
        sid for sid, sess in sessions_store.items()
        if (now - sess.created_at).total_seconds() > SESSION_TIMEOUT
    ]
    for sid in expired:
        logger.info(f"Removing expired session: {sid}")
        del sessions_store[sid]


def run_timeseries_analysis(
        session_id: str,
        ref_bytes: bytes,
        def_bytes_list: List[bytes],
        deg_e: int,
        deg_n: int,
        type_curve: str
):
    """
    Полная реализация пайплайна µDIC из документации
    Сохраняет результаты в sessions_store
    """
    if not MUDIC_AVAILABLE:
        raise ImportError("µDIC library is missing")

    session = sessions_store[session_id]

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

            # Проверяем, чтобы изображения были достаточно большими
            if h < 100 or w < 100:
                raise ValueError("Images are too small for analysis (min 100x100)")

            # 3. Загружаем через официальный метод muDIC
            logger.info(f"[{session_id}] Loading images...")
            images, len_images = dic.IO.image_stack_from_folder(temp_dir, file_type='.tif')
            logger.info(f"[{session_id}] Loaded {len(images)} images")

            mesher = dic.Mesher(deg_e=deg_e, deg_n=deg_n, type=type_curve)

            # 4. Генерация сетки
            logger.info(f"[{session_id}] Generating mesh...")
            mesh = mesher.mesh(images, Xc1=20.0,  Xc2=250.0,  Yc1=20.0,  Yc2=250, GUI=False)

            settings = dic.DICInput(mesh, images)
            settings.max_nr_im = 500
            settings.maxit = 1000
            settings.tol = 1.e-7
            settings.pad = 0
            settings.interpolation_order = 4

            logger.info(f"[{session_id}] Running DIC analysis...")
            dic_job = dic.DICAnalysis(settings)
            dic_results = dic_job.run()

            fields = dic.post.viz.Fields(dic_results, upscale=10)
            viz = dic.Visualizer(fields, images=images)

            # Генерируем все нужные изображения
            logger.info(f"[{session_id}] Generating visualization images...")

            result_images = {
                "displacement_y": viz.show(
                    field="displacement", component=(1, 1), frame=-1, web=True
                ),
                "displacement_x": viz.show(
                    field="displacement", component=(0, 0), frame=-1, web=True
                ),
                "deformationgradient_x": viz.show(
                    field="deformationgradient", component=(0, 0), frame=-1, web=True
                ),
                "deformationgradient_y": viz.show(
                    field="deformationgradient", component=(1, 1), frame=-1, web=True
                ),
                "deformationgradient_xy": viz.show(
                    field="deformationgradient", component=(1, 0), frame=-1, web=True
                ),
            }

            # Сохраняем результаты в сессию
            session.images = result_images
            session.status = "completed"
            session.completed_at = datetime.now()
            session.metadata.update({
                "frame_count": len_images,
                "deg_e": deg_e,
                "deg_n": deg_n,
                "type_curve": type_curve
            })

            logger.info(f"[{session_id}] Analysis completed successfully")

        except Exception as e:
            logger.exception(f"[{session_id}] Analysis failed")
            session.status = "failed"
            session.error = str(e)
            session.completed_at = datetime.now()
            raise RuntimeError(f"Analysis failed: {str(e)}")


# ===== ЭНДПОИНТЫ =====

@app.post("/dic/analyze-series")
async def analyze_series(
        reference: UploadFile = File(...),
        deformed: List[UploadFile] = File(...),
        deg_e: int = 3,
        deg_n: int = 3,
        type_curve: str = "q4"
):
    """
    Запускает анализ временной серии.
    Возвращает session_id для получения результатов.

    Parameters:
    - reference: Reference изображение (1 файл)
    - deformed: List deformed изображений (от 1 до 30 файлов)
    - deg_e: Степень элементов (по умолчанию 3)
    - deg_n: Степень узлов (по умолчанию 3)
    - type_curve: Тип кривой ("q4", "spline" и т.д., по умолчанию "q4")
    """
    start_time = time.time()
    session_id = str(uuid.uuid4())

    # Очищаем истекшие сессии
    cleanup_expired_sessions()

    if len(deformed) > 30:
        raise HTTPException(status_code=400, detail="Max 30 deformed frames allowed")

    if len(deformed) == 0:
        raise HTTPException(status_code=400, detail="At least 1 deformed image required")

    try:
        # Создаём сессию
        session = AnalysisSession(
            session_id=session_id,
            status="processing",
            created_at=datetime.now()
        )
        sessions_store[session_id] = session
        logger.info(f"Created session: {session_id}")

        # Читаем файлы
        ref_content = await reference.read()
        def_contents = []
        for file in deformed:
            def_contents.append(await file.read())

        # Запускаем анализ в отдельном потоке
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(
            executor,
            run_timeseries_analysis,
            session_id,
            ref_content,
            def_contents,
            deg_e,
            deg_n,
            type_curve
        )

        return JSONResponse(
            status_code=202,  # Accepted
            content={
                "status": "analysis_started",
                "session_id": session_id,
                "message": f"Use GET /dic/status/{session_id} to check status or GET /dic/{session_id}/{{image_type}} to get results"
            }
        )

    except Exception as e:
        logger.error(f"[{session_id}] API Error: {e}")
        if session_id in sessions_store:
            sessions_store[session_id].status = "failed"
            sessions_store[session_id].error = str(e)

        return JSONResponse(
            status_code=500,
            content={
                "status": "error",
                "session_id": session_id,
                "error": str(e),
                "processing_time": time.time() - start_time
            }
        )


@app.get("/dic/status/{session_id}")
async def get_status(session_id: str):
    """
    Проверяет статус анализа сессии
    """
    cleanup_expired_sessions()

    if session_id not in sessions_store:
        raise HTTPException(status_code=404, detail="Session not found or expired")

    session = sessions_store[session_id]

    return JSONResponse(
        content={
            "session_id": session_id,
            "status": session.status,  # "processing", "completed", "failed"
            "created_at": session.created_at.isoformat(),
            "completed_at": session.completed_at.isoformat() if session.completed_at else None,
            "error": session.error,
            "available_images": list(session.images.keys()) if session.status == "completed" else [],
            "metadata": session.metadata
        }
    )


@app.get("/dic/{session_id}/{image_type}")
async def get_plot(
        session_id: str,
        image_type: str
):
    """
    Получает конкретное изображение из результатов анализа.

    Parameters:
    - session_id: ID сессии анализа
    - image_type: Тип изображения (displacement_x, displacement_y,
                  deformationgradient_x, deformationgradient_y, deformationgradient_xy)

    Example:
    GET /dic/550e8400-e29b-41d4-a716-446655440000/displacement_y
    """
    cleanup_expired_sessions()

    if session_id not in sessions_store:
        raise HTTPException(status_code=404, detail="Session not found or expired")

    session = sessions_store[session_id]

    # Проверяем статус
    if session.status == "processing":
        raise HTTPException(
            status_code=202,
            detail="Analysis still in progress. Check /status endpoint"
        )

    if session.status == "failed":
        raise HTTPException(
            status_code=500,
            detail=f"Analysis failed: {session.error}"
        )

    # Проверяем тип изображения
    valid_types = list(session.images.keys())
    if image_type not in valid_types:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid image_type. Available: {valid_types}"
        )

    img_bytes = session.images[image_type]
    logger.info(img_bytes)
    logger.info(f"[{session_id}] Returning image: {image_type}")

    return StreamingResponse(
        io.BytesIO(img_bytes),
        media_type="image/png",
        headers={"Content-Disposition": f'inline; filename="{image_type}.png"'}
    )


@app.get("/dic/list-sessions")
async def list_sessions():
    """
    Список всех активных сессий (для отладки)
    """
    cleanup_expired_sessions()

    sessions_info = []
    for sid, sess in sessions_store.items():
        sessions_info.append({
            "session_id": sid,
            "status": sess.status,
            "created_at": sess.created_at.isoformat(),
            "completed_at": sess.completed_at.isoformat() if sess.completed_at else None,
            "image_count": len(sess.images)
        })

    return JSONResponse(
        content={
            "total_sessions": len(sessions_info),
            "sessions": sessions_info
        }
    )


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "mudic_available": MUDIC_AVAILABLE,
        "active_sessions": len(sessions_store)
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)