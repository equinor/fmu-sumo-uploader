#!/usr/bin/env python

"""Upload data to Sumo from FMU."""

import argparse
import logging
import os
import warnings
from pathlib import Path
from typing import Any

import tenacity as tn
from ert.plugins.plugin_manager import hook_implementation

try:
    from ert import ErtScript
except ModuleNotFoundError:
    from res.job_queue import ErtScript

from sumo.wrapper import SumoClient

from fmu.sumo import uploader
from fmu.sumo.uploader._logger import (
    get_uploader_logger,
    set_uploader_verbosity,
)

uploader_client_id = "a65dc4cc-3dec-43df-9599-e66d3abc4dca"

logger = get_uploader_logger()


# This documentation is for sumo_uploader as an ERT workflow
DESCRIPTION = """SUMO_UPLOAD will upload files to Sumo. The typical use case
is as add-on to post-processing workflows which aggregate data across an
ensemble and stores the results outside the realization folders.

SUMO_UPLOAD depends on the current case being registered in Sumo (done through
the ``WF_CREATE_CASE_METADATA`` workflow job) and on data being exported
with ``fmu-dataio``.

``fmu-dataio`` must be used to produce metadata for each file
to be uploaded to Sumo.
SUMO_UPLOAD automatically uploads all files that ``fmu-dataio`` has exported from the FMU workflow.

The ``WF_CREATE_CASE_METADATA`` workflow job must run *before* all SUMO_UPLOAD
instances to ensure the case is registered in Sumo before data are uploaded.

SUMO_UPLOAD is implemented both as FORWARD_JOB and WORKFLOW_JOB and can be called from
both contexts when running ERT.

It is recommended to upload files immediately after they are produced, rather than
lumping all SUMO_UPLOADs at the end of the ERT config file.

"""

EXAMPLES = """``<SUMO_CASEPATH>`` must be defined. It is typically defined in the ERT config,
and normally set to ``<SCRATCH>/<USER>/<CASE_DIR>``
e.g. ``/scratch/myfield/myuser/mycase/``

Note! Filenames produced by FMU workflows use "--" as separator.

``<SUMO_ENV>`` is set as environment variable, with a fallback to ``prod`` if it is not defined.

FORWARD_MODEL example::

  FORWARD_MODEL XX -- Some other job that makes data
  FORWARD_MODEL SUMO_UPLOAD

WORKFLOW_JOB example::

  <MY_JOB> -- The workflow job that creates data
  SUMO_UPLOAD <SUMO_CASEPATH>

"""


def main() -> None:
    """Entry point from command line (e.g. ERT FORWARD_JOB)."""

    parser = _get_parser()
    args = parser.parse_args()

    set_uploader_verbosity(logging.DEBUG if args.debug else logging.INFO)

    # Legacy? Still needed?
    args.casepath = os.path.expandvars(args.casepath)

    _check_arguments(args)

    sumo_upload_main(
        casepath=args.casepath,
        metadata_path=args.metadata_path,
        sumo_mode=args.sumo_mode,
    )


@tn.retry(
    stop=tn.stop_after_attempt(6),
    wait=tn.wait_exponential(multiplier=1, exp_base=2),
)
def _get_sumo_client(env: str, client_id: str) -> SumoClient:
    return SumoClient(env=env, client_id=client_id)


def _connect_to_sumo() -> SumoClient:
    """Connect to the Sumo environment given by the SUMO_ENV env var."""

    env = os.environ.get("SUMO_ENV", "prod")
    if env not in ["preview", "dev", "test", "prod", "localhost"]:
        warnings.warn(f"Non-standard environment: {env}")

    sumoclient = _get_sumo_client(env, uploader_client_id)
    logger.info("Connection to Sumo established, env=%s", env)
    return sumoclient


def _log_upload_exception(
    err: Exception,
    sumoclient: SumoClient | None,
    case_metadata_path: Path | None,
    case: uploader.CaseOnDisk | None,
) -> None:
    """Log an upload problem locally, and to Sumo if we got that far."""

    err = err.with_traceback(None)
    logger.warning(f"Problem related to Sumo upload: {err} {type(err)}")

    if sumoclient is None:
        return

    try:
        sumo_logger = sumoclient.getLogger("fmu-sumo-uploader")
        sumo_logger.propagate = False
        sumo_logger.warning(
            "Problem related to Sumo upload for case: %s; %s %s",
            case_metadata_path,
            err,
            type(err),
            extra={
                "objectUuid": case.fmu_case_uuid if case is not None else None
            },
        )
    except Exception:
        logger.warning("Failed logging to exception to Sumo")


def sumo_upload_main(
    casepath: str,
    metadata_path: str,
    sumo_mode: str = "copy",
) -> None:
    """A "main" function that can be used both from command line and from ERT workflow"""

    logger.debug("Running fmu_uploader_main()")

    # Catch-all to ensure FMU workflow keeps running even if something happens.
    # This should be a temporary solution to be re-evaluated in the future.

    sumoclient: SumoClient | None = None
    case_metadata_path: Path | None = None
    case: uploader.CaseOnDisk | None = None
    try:
        # establish the connection to Sumo
        sumoclient = _connect_to_sumo()

        # initiate the case on disk object
        logger.info("Case-relative metadata path is %s", metadata_path)
        case_metadata_path = Path(casepath) / Path(metadata_path)
        logger.info("case_metadata_path is %s", case_metadata_path)

        logger.info("Sumo mode: %s", sumo_mode)

        case = uploader.CaseOnDisk(
            case_metadata_path,
            sumoclient,
            sumo_mode,
            casepath,
        )
        # add files to the case on disk object
        case.add_files()
        logger.info("%s files has been added", str(len(case.files)))

        if len(case.files) == 0:
            logger.debug("There are 0 (zero) files.")
            logger.info("No files found - aborting ")
            return

        # upload the indexed files
        logger.info("Starting upload")
        case.upload()
        logger.info("Upload done")

    except Exception as err:
        _log_upload_exception(err, sumoclient, case_metadata_path, case)


class SumoUpload(ErtScript):
    """A class with a run() function that can be registered as an ERT plugin.

    This is used for the ERT workflow context."""

    # pylint: disable=too-few-public-methods
    def run(self, *args: str) -> None:
        # pylint: disable=no-self-use
        """Parse with a simplified command line parser, for ERT only,
        call sumo_upload_main()"""

        set_uploader_verbosity(logging.WARNING)

        logger.debug("Calling run() on SumoUpload")
        parser = _get_parser()
        parsed_args = parser.parse_args(args)
        _check_arguments(parsed_args)
        sumo_upload_main(
            casepath=parsed_args.casepath,
            metadata_path=parsed_args.metadata_path,
            sumo_mode=parsed_args.sumo_mode,
        )


def _get_parser() -> argparse.ArgumentParser:
    """Construct parser object for sumo_upload."""

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "casepath", type=str, help="Absolute path to case root"
    )
    parser.add_argument(
        "searchpath",
        type=str,
        help="The 'searchpath' argument is ignored as of version 2.0.0, and can safely be removed",
        nargs="?",
    )
    parser.add_argument(
        "env",
        type=str,
        help="The 'env' argument is ignored and can safely be removed.",
        nargs="?",
    )
    parser.add_argument(  # TODO: remove completely when warning has been in a couple of Komodo versions
        "--config_path",
        type=str,
        help="Deprecated and should not be used",
    )
    parser.add_argument(
        "--sumo_mode",
        type=str,
        help="copy or move files to cloud storage",
        default="copy",
    )

    parser.add_argument(
        "--metadata_path",
        type=str,
        help="Case-relative path to case metadata",
        default="share/metadata/fmu_case.yml",
    )
    parser.add_argument(
        "-v", "--verbose", action="store_true", help="Verbose output"
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Debug output, more verbose than --verbose",
    )

    return parser


def _check_arguments(args: argparse.Namespace) -> None:
    """Do sanity check of the input arguments."""

    logger.debug("Running check_arguments()")
    logger.debug("Arguments are: %s", str(vars(args)))

    if args.searchpath is not None:
        warnings.warn(
            "The 'searchpath' argument is ignored as of fmu-sumo-uploader 2.0.0, and can safely be removed",
            category=FutureWarning,
        )

    if (
        args.config_path is not None
    ):  # TODO: remove completely when warning has been in a couple of Komodo versions
        warnings.warn(
            "The 'config_path' argument is ignored as of fmu-sumo-uploader 2.12.0, and can safely be removed",
            category=FutureWarning,
        )

    if args.env:
        if args.env == "prod":
            warnings.warn(
                "The argument 'env' is ignored and can safely be removed.",
                FutureWarning,
            )
        else:
            if os.getenv("SUMO_ENV") is None:
                raise ValueError(
                    "Setting sumo environment through argument input is not allowed. "
                    "It must be set as an environment variable SUMO_ENV"
                )

    if not Path(args.casepath).is_absolute():
        if args.casepath.startswith("<") and args.casepath.endswith(">"):
            raise ValueError("ERT variable is not defined: %s", args.casepath)
        raise ValueError(
            f"Provided casepath '{args.casepath}' must be an absolute path to the case root"
        )

    if not Path(args.casepath).exists():
        raise ValueError(
            f"Provided case path '{args.casepath}' does not exist"
        )

    logger.debug("check_arguments() has ended")


@hook_implementation
def legacy_ertscript_workflow(config: Any) -> None:
    """Hook the SumoUpload class into ERT with the name SUMO_UPLOAD,
    and inject documentation"""
    workflow = config.add_workflow(SumoUpload, "SUMO_UPLOAD")
    workflow.parser = _get_parser
    workflow.description = DESCRIPTION
    workflow.examples = EXAMPLES
    workflow.category = "export"
