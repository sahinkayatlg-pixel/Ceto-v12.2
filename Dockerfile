FROM python:3.12-slim
WORKDIR /app
COPY profit_lab/profit_engine_v1.py profit_lab/regime_engine.py profit_lab/paper_pilot.py profit_lab/test_pilot.py ./
RUN python -m py_compile profit_engine_v1.py regime_engine.py paper_pilot.py && python -m unittest -v test_pilot
ENV PYTHONUNBUFFERED=1
CMD ["python","paper_pilot.py"]
