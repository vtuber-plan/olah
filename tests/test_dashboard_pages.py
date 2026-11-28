"""HTML dashboard pages (/ and /repos) rendered through the app's Jinja templates."""
import importlib

import httpx
import pytest

CACHED_REPOS = (("models", "org/model"), ("datasets", "org/dataset"), ("spaces", "org/space"))


@pytest.fixture
def dashboard_app(tmp_path):
    server_module = importlib.import_module("olah.server")
    app = server_module.app
    had_settings = hasattr(app.state, "app_settings")
    previous_settings = app.state.app_settings if had_settings else None

    settings = server_module.AppSettings()
    settings.config.repos_path = str(tmp_path / "cache")
    settings.config.mirror_scheme = "https"
    settings.config.mirror_netloc = "mirror.example:8090"
    app.state.app_settings = settings

    for repo_type, repo in CACHED_REPOS:
        (tmp_path / "cache" / "api" / repo_type / repo).mkdir(parents=True)

    yield app

    if had_settings:
        app.state.app_settings = previous_settings
    else:
        del app.state.app_settings


async def _get(app, path):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://olah.test"
    ) as client:
        return await client.get(path)


@pytest.mark.asyncio
async def test_index_page_renders_mirror_endpoint(dashboard_app):
    response = await _get(dashboard_app, "/")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "<code>https://mirror.example:8090</code>" in response.text


@pytest.mark.asyncio
async def test_repos_page_lists_cached_repositories(dashboard_app):
    response = await _get(dashboard_app, "/repos")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    for _, repo in CACHED_REPOS:
        assert f'<div class="repo-tile">{repo}</div>' in response.text
