"""Hermes plugin: talk to your agent from Linear comments, with no open port."""


def register(ctx) -> None:
    from .adapter import register_platform

    register_platform(ctx)


__all__ = ["register"]
