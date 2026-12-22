def post_worker_init(worker):
    """Warm only after Gunicorn has forked and loaded this worker's WSGI app."""
    warm = getattr(worker.wsgi, "extensions", {}).get("warm_search_pool")
    if warm is not None:
        warm()
