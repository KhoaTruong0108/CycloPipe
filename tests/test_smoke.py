from pipeline import AsyncPipelineRunner


def test_package_import() -> None:
    assert AsyncPipelineRunner is not None
