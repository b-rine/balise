from fastapi import Request


class NotAuthenticated(Exception):
    """Raised by require_ui_session; app/main.py's exception handler turns
    this into a redirect to /ui/login rather than a 401 JSON body -- the
    JSON API's require_api_key (app/auth.py) is a separate, unrelated auth
    mechanism for browser-unfriendly API clients."""


def require_ui_session(request: Request) -> None:
    if not request.session.get("authenticated"):
        raise NotAuthenticated()
