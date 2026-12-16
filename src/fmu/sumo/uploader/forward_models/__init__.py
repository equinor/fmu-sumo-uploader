import os

from ert import (
    ForwardModelStepDocumentation,
    ForwardModelStepJSON,
    ForwardModelStepPlugin,
    ForwardModelStepValidationError,
    plugin,
)
from ert.plugins.plugin_manager import hook_implementation

from fmu.sumo.uploader.scripts.sumo_upload import DESCRIPTION, EXAMPLES


class SumoUpload(ForwardModelStepPlugin):
    def __init__(self) -> None:
        super().__init__(
            name="SUMO_UPLOAD",
            command=[
                "sumo_upload",
                "<SUMO_CASEPATH>",
                "--config_path",  # TODO: remove completely when warning has been in a couple of Komodo versions
                "<SUMO_CONFIG_PATH>",
                "--sumo_mode",
                "<SUMO_MODE>",
            ],
            default_mapping={
                "<SUMO_MODE>": "copy",
                "<SUMO_CONFIG_PATH>": "something",
            },
            stderr_file="sumo_upload.stderr",
            stdout_file="sumo_upload.stdout",
        )

    def validate_pre_realization_run(
        self, fm_step_json: ForwardModelStepJSON
    ) -> ForwardModelStepJSON:
        return fm_step_json

    def validate_pre_experiment(
        self, fm_step_json: ForwardModelStepJSON
    ) -> None:
        env = os.environ.get("SUMO_ENV", "prod")
        if env not in ["preview", "dev", "test", "prod"]:
            raise ForwardModelStepValidationError(
                f"Invalid value for environment variable 'SUMO_ENV': {env}. Valid values are preview, dev, test and prod."
            )

    @staticmethod
    def documentation() -> ForwardModelStepDocumentation | None:
        return ForwardModelStepDocumentation(
            description=DESCRIPTION,
            examples=EXAMPLES,
            category="export",
            source_package="fmu.sumo.uploader",
        )


@hook_implementation
@plugin(name="fmu_sumo_uploader")
def installable_forward_model_steps() -> list[type[ForwardModelStepPlugin]]:
    return [SumoUpload]
