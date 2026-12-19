import pytest

from tools.profiles import ProfilesTools


def _write_executable(path, body):
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)


def _setup_project(tmp_path, monkeypatch, python_version):
    """Run the project setup in cloud mode, with a python3 on PATH that reports python_version."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _write_executable(bin_dir / "python3", f"echo '{python_version}'")
    _write_executable(bin_dir / "pip3", "exit 0")
    monkeypatch.setenv("PATH", str(bin_dir), prepend=":")
    monkeypatch.setenv("IS_CLOUD_BASED", "true")

    tools = ProfilesTools.__new__(ProfilesTools)
    return tools.setup_new_profiles_project(str(tmp_path / "project"))


@pytest.mark.parametrize("minor", [10, 11, 12, 13])
def test_setup_accepts_supported_python(tmp_path, monkeypatch, minor):
    result = _setup_project(tmp_path, monkeypatch, (3, minor))

    assert result["status"] == "success", result["errors"]
    assert result["errors"] == []
    assert f"Python 3.{minor} detected. Version requirement satisfied." in result["messages"]


@pytest.mark.parametrize("version", [(2, 7), (3, 9), (3, 14), (4, 10)])
def test_setup_rejects_unsupported_python(tmp_path, monkeypatch, version):
    result = _setup_project(tmp_path, monkeypatch, version)

    assert result["status"] == "failure"
    assert result["errors"] == [
        f"Python version {version[0]}.{version[1]} detected. Python 3.10 to 3.13 is required."
    ]
