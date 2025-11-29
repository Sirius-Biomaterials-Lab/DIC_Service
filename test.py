# import asyncio
# import logging
# import time
# import uuid
# from concurrent.futures import ThreadPoolExecutor
# from io import BytesIO
# from typing import List, Dict, Any
#
# from fastapi import FastAPI, File, UploadFile, HTTPException
# from fastapi.responses import StreamingResponse
# from matplotlib import pyplot as plt
# from starlette.requests import Request
#
# # === Импорт µDIC ===
# try:
#     import muDIC as dic
#
#     MUDIC_AVAILABLE = True
# except ImportError:
#     MUDIC_AVAILABLE = False
#     logging.warning("µDIC not installed.")
#
# logging.basicConfig(level=logging.INFO)
# logger = logging.getLogger(__name__)
#
# app = FastAPI()
# logger = logging.getLogger(__name__)
#
# # In-memory хранилище результатов анализа
# # Структура: {session_id: {"status": "processing|completed|error", "data": {...}, "plots": {...}, "created_at": timestamp}}
# analysis_cache: Dict[str, Dict[str, Any]] = {}
#
# # Таймаут для автоочистки (сессия удаляется через N секунд)
# SESSION_TIMEOUT = 3600  # 1 час
#
# # Executor для блокирующих операций
# executor = ThreadPoolExecutor(max_workers=4)
#
#
# def run_timeseries_analysis(ref_content, def_contents, deg_e, deg_n, type_curve):
#     """
#     Возвращает (plots_dict, summary_data)
#
#     plots_dict: {frame_number: img_bytes}
#     summary_data: любые метаданные анализа
#     """
#     plots = {}
#     summary_data = {}
#
#     # Твоя логика анализа...
#
#     for frame in range(len(def_contents)):
#         # Генерируем изображение
#         analyzer.show(frame=frame, return_bytes=True)
#
#         # Сохраняем как bytes
#         img_buffer = BytesIO()
#         plt.savefig(img_buffer, format='png', dpi=500)
#         plots[frame] = img_buffer.getvalue()
#
#     summary_data = {
#         "deg_e": deg_e,
#         "deg_n": deg_n,
#         "type_curve": type_curve,
#         "frames_processed": len(def_contents)
#     }
#
#     return plots, summary_data
#
# def cleanup_old_sessions():
#     """Удаляет старые сессии"""
#     current_time = time.time()
#     expired_sessions = [
#         sid for sid, data in analysis_cache.items()
#         if current_time - data.get("created_at", 0) > SESSION_TIMEOUT
#     ]
#     for sid in expired_sessions:
#         del analysis_cache[sid]
#         logger.info(f"Cleaned up session {sid}")
#
#
# @app.post("/dic/analyze-series")
# async def analyze_series(
#         request: Request,
#         reference: UploadFile = File(...),
#         deformed: List[UploadFile] = File(...),
#         deg_e: int,
#         deg_n: int,
#         type_curve: str
# ) -> Dict[str, Any]:
#
#     """
#     Принимает Reference и Deformed изображения.
#     Возвращает session_id для последующего получения результатов.
#     """
#     start_time = time.time()
#     session_id = str(uuid.uuid4())
#
#     if len(deformed) > 30:
#         raise HTTPException(status_code=400, detail="Max 30 deformed frames allowed")
#
#     if len(deformed) == 0:
#         raise HTTPException(status_code=400, detail="At least 1 deformed image required")
#
#     try:
#         user_id = request.headers.get("X-User-ID", "anonymous")
#         client_ip = request.client.host
#         # Инициализируем сессию со статусом "processing"
#         analysis_cache[session_id] = {
#             "status": "processing",
#             "data": None,
#             "plots": {},
#             "created_at": time.time(),
#             "user_id": user_id,
#             "frame_count": len(deformed)
#         }
#
#         # Читаем файлы
#         ref_content = await reference.read()
#         def_contents = []
#         for file in deformed:
#             def_contents.append(await file.read())
#
#         # Запускаем анализ в отдельном потоке
#         loop = asyncio.get_event_loop()
#
#         # Задача для обработки в фоне
#         async def process_analysis():
#             try:
#                 plots, summary_data = await loop.run_in_executor(
#                     executor,
#                     run_timeseries_analysis,
#                     ref_content,
#                     def_contents,
#                     deg_e,
#                     deg_n,
#                     type_curve
#                 )
#
#                 # Сохраняем результаты
#                 analysis_cache[session_id]["data"] = summary_data
#                 analysis_cache[session_id]["plots"] = plots
#                 analysis_cache[session_id]["status"] = "completed"
#                 analysis_cache[session_id]["processing_time"] = time.time() - start_time
#
#                 logger.info(f"Session {session_id} completed in {time.time() - start_time:.2f}s")
#
#             except Exception as e:
#                 logger.error(f"Analysis error for session {session_id}: {e}")
#                 analysis_cache[session_id]["status"] = "error"
#                 analysis_cache[session_id]["error"] = str(e)
#
#         # Запускаем обработку в фоне (не ждем)
#         asyncio.create_task(process_analysis())
#
#         # Очищаем старые сессии
#         cleanup_old_sessions()
#
#         return {
#             "status": "queued",
#             "session_id": session_id,
#             "message": "Analysis started. Use session_id to retrieve results.",
#             "check_status_url": f"/dic/analyze-series/{session_id}/status"
#         }
#
#     except Exception as e:
#         logger.error(f"Error creating analysis session: {e}")
#         if session_id in analysis_cache:
#             del analysis_cache[session_id]
#         raise HTTPException(status_code=500, detail=str(e))
#
#
# @app.get("/dic/analyze-series/{session_id}/status")
# async def get_analysis_status(session_id: str) -> Dict[str, Any]:
#     """
#     Получить статус анализа.
#     """
#     if session_id not in analysis_cache:
#         raise HTTPException(status_code=404, detail="Session not found")
#
#     session = analysis_cache[session_id]
#     status = session["status"]
#
#     return {
#         "status": status,
#         "session_id": session_id,
#         "frame_count": session.get("frame_count", 0),
#         "processing_time": session.get("processing_time"),
#         "created_at": session.get("created_at"),
#         "error": session.get("error") if status == "error" else None
#     }
#
#
# @app.get("/dic/analyze-series/{session_id}/plot/{frame}")
# async def get_plot(session_id: str, frame: int) -> StreamingResponse:
#     """
#     Получить конкретное изображение по номеру фрейма.
#     Возвращает PNG.
#     """
#     if session_id not in analysis_cache:
#         raise HTTPException(status_code=404, detail="Session not found")
#
#     session = analysis_cache[session_id]
#
#     if session["status"] != "completed":
#         raise HTTPException(
#             status_code=400,
#             detail=f"Analysis not completed. Current status: {session['status']}"
#         )
#
#     if frame not in session["plots"]:
#         raise HTTPException(status_code=404, detail=f"Frame {frame} not found")
#
#     img_bytes = session["plots"][frame]
#
#     return StreamingResponse(
#         BytesIO(img_bytes),
#         media_type="image/png",
#         headers={"Content-Disposition": f"inline; filename=plot_frame_{frame}.png"}
#     )
#
#
# @app.get("/dic/analyze-series/{session_id}/plot/{frame}/base64")
# async def get_plot_base64(session_id: str, frame: int) -> Dict[str, str]:
#     """
#     Получить изображение как base64 (для встраивания в JSON/HTML).
#     """
#     if session_id not in analysis_cache:
#         raise HTTPException(status_code=404, detail="Session not found")
#
#     session = analysis_cache[session_id]
#
#     if session["status"] != "completed":
#         raise HTTPException(
#             status_code=400,
#             detail=f"Analysis not completed. Current status: {session['status']}"
#         )
#
#     if frame not in session["plots"]:
#         raise HTTPException(status_code=404, detail=f"Frame {frame} not found")
#
#     img_bytes = session["plots"][frame]
#     img_base64 = base64.b64encode(img_bytes).decode()
#
#     return {
#         "session_id": session_id,
#         "frame": frame,
#         "image": f"data:image/png;base64,{img_base64}"
#     }
#
#
# @app.get("/dic/analyze-series/{session_id}/all-plots")
# async def get_all_plots_info(session_id: str) -> Dict[str, Any]:
#     """
#     Получить информацию о всех доступных графиках (без самих изображений).
#     """
#     if session_id not in analysis_cache:
#         raise HTTPException(status_code=404, detail="Session not found")
#
#     session = analysis_cache[session_id]
#
#     if session["status"] != "completed":
#         raise HTTPException(
#             status_code=400,
#             detail=f"Analysis not completed. Current status: {session['status']}"
#         )
#
#     return {
#         "session_id": session_id,
#         "frame_count": len(session["plots"]),
#         "available_frames": list(session["plots"].keys()),
#         "data_summary": session.get("data"),
#         "processing_time": session.get("processing_time"),
#         "plot_urls": [
#             f"/dic/analyze-series/{session_id}/plot/{frame}"
#             for frame in session["plots"].keys()
#         ]
#     }
#
#
# @app.delete("/dic/analyze-series/{session_id}")
# async def delete_session(session_id: str) -> Dict[str, str]:
#     """
#     Удалить сессию и освободить память.
#     """
#     if session_id not in analysis_cache:
#         raise HTTPException(status_code=404, detail="Session not found")
#
#     del analysis_cache[session_id]
#     logger.info(f"Session {session_id} deleted")
#
#     return {"status": "deleted", "session_id": session_id}
