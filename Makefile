test:
	python -m unittest discover -s tests
demo:
	PYTHONPATH=src python -m cursor_sync demo
mock:
	python tools/mock_server.py
