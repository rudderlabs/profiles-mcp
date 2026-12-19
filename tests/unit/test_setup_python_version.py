import pytest

from tools.profiles import ProfilesTools


def _write_executable(path, body):
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)


def _setup_project(tmp_path, monkeypatch, python3_body, cloud=True):
    """Run the project setup with only a fake python3 on PATH, as on a machine where uv supplies Python: no pip."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _write_executable(bin_dir / "python3", python3_body)
    monkeypatch.setenv("PATH", str(bin_dir))
    monkeypatch.setenv("IS_CLOUD_BASED", "true" if cloud else "false")

    tools = ProfilesTools.__new__(ProfilesTools)
    return tools.setup_new_profiles_project(str(tmp_path / "project"))


@pytest.mark.parametrize("minor", [10, 11, 12, 13])
def test_setup_accepts_supported_python(tmp_path, monkeypatch, minor):
    result = _setup_project(tmp_path, monkeypatch, f"echo '(3, {minor})'")

    assert result["status"] == "success", result["errors"]
    assert result["errors"] == []
    assert f"Python 3.{minor} detected. Version requirement satisfied." in result["messages"]


@pytest.mark.parametrize("version", [(2, 7), (3, 9), (3, 14), (4, 10)])
def test_setup_rejects_unsupported_python(tmp_path, monkeypatch, version):
    result = _setup_project(tmp_path, monkeypatch, f"echo '{version}'")

    assert result["status"] == "failure"
    assert result["errors"] == [
        f"Python version {version[0]}.{version[1]} detected. Python 3.10 to 3.13 is required."
    ]


def test_local_setup_installs_with_the_pip_of_the_project_venv(tmp_path, monkeypatch):
    # "python3 -m venv .venv" creates a venv whose pip records what it is asked to install.
    python3_body = """if [ "$1" = "-c" ]; then echo '(3, 13)'; exit 0; fi
/bin/mkdir -p .venv/bin
printf '#!/bin/sh\\necho "$@" >> installed\\n' > .venv/bin/pip
/bin/chmod +x .venv/bin/pip"""

    result = _setup_project(tmp_path, monkeypatch, python3_body, cloud=False)

    assert result["status"] == "success", result["errors"]
    assert result["errors"] == []
    assert (tmp_path / "project" / "installed").read_text().splitlines() == [
        "install profiles-rudderstack",
        "install profiles_mlcorelib",
    ]
