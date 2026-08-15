from fastapi import Request


class NotAuthenticated(Exception):
    """Caught in app/main.py and turned into a redirect to /ui/login (separate from the API's require_api_key)."""


def require_ui_session(request: Request) -> None:
    if not request.session.get("authenticated"):
        raise NotAuthenticated()
