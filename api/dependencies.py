from fastapi import Request

from common.config import Settings
from common.queue import TaskQueue


def get_queue(request: Request) -> TaskQueue:

    return request.app.state.queue


def get_app_settings(request: Request) -> Settings:

    return request.app.state.settings