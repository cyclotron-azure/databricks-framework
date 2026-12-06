"""Static checks for the ADF SQL -> ADLS Gen2 definitions.

Runs offline. The repo's real ADF folder must validate cleanly, and each
deliberately broken copy must be rejected (proves the validator has teeth).
"""
import importlib.util
import json
import shutil
import sys
from pathlib import Path

import pytest

ADF_ROOT = Path(__file__).resolve().parents[1] / "ADF" / "adf_onprem_sql_ingestion"

_spec = importlib.util.spec_from_file_location("validate_adf", ADF_ROOT / "tools" / "validate_adf.py")
validate_adf = importlib.util.module_from_spec(_spec)
sys.modules["validate_adf"] = validate_adf  # required by @dataclass during exec
_spec.loader.exec_module(validate_adf)


def _copy(tmp_path: Path) -> Path:
    root = tmp_path / "adf"
    shutil.copytree(ADF_ROOT, root, ignore=shutil.ignore_patterns("tools", "docs", "__pycache__"))
    return root


def _edit(root: Path, rel: str, fn) -> None:
    p = root / rel
    data = json.loads(p.read_text(encoding="utf-8"))
    fn(data)
    p.write_text(json.dumps(data, indent=2), encoding="utf-8")


def _child_acts(d):
    return {a["name"]: a for a in d["properties"]["activities"]}


def test_repository_definitions_are_valid():
    res = validate_adf.validate(ADF_ROOT)
    assert res.errors == []


def test_full_load_flow_resources_present():
    for rel in [
        "linkedService/LS_AzureSQL_Source.json",
        "linkedService/LS_AzureSQL_Metadata.json",
        "linkedService/LS_AzureADLS_FullLoad.json",
        "dataset/DS_AzureSQL_Metadata.json",
        "dataset/DS_AzureSQL_Source.json",
        "dataset/DS_AzureADLS_FullLoad.json",
        "pipeline/PL_Master_Full_Load.json",
        "pipeline/PL_Copy_SqlTable_To_ADLS.json",
    ]:
        assert (ADF_ROOT / rel).is_file(), rel


def test_full_load_sql_connections_use_key_vault_password_and_default_azure_ir():
    for name in ("LS_AzureSQL_Source", "LS_AzureSQL_Metadata"):
        ls = json.loads((ADF_ROOT / "linkedService" / f"{name}.json").read_text(encoding="utf-8"))
        props = ls["properties"]
        assert props["type"] == "AzureSqlDatabase"
        assert "connectVia" not in props
        assert props["typeProperties"] == {
            "server": "sql-server-db-framework.database.windows.net",
            "database": "sql-db-framework",
            "encrypt": "mandatory",
            "trustServerCertificate": False,
            "authenticationType": "SQL",
            "userName": "insightsadmin",
            "password": {
                "type": "AzureKeyVaultSecret",
                "store": {"referenceName": "LS_AzureKeyVault", "type": "LinkedServiceReference"},
                "secretName": "azuresql-password",
            },
        }


def test_adls_uses_key_vault_account_key_no_inline_secret():
    ls = json.loads((ADF_ROOT / "linkedService" / "LS_AzureADLS_FullLoad.json").read_text(encoding="utf-8"))
    tp = ls["properties"]["typeProperties"]
    assert tp["url"] == "https://adlscyclotroninsights.dfs.core.windows.net/"
    assert tp["accountKey"] == {
        "type": "AzureKeyVaultSecret",
        "store": {"referenceName": "LS_AzureKeyVault", "type": "LinkedServiceReference"},
        "secretName": "adls-account-key",
    }


def test_full_load_uses_azure_datasets_and_audit_connection():
    master = json.loads((ADF_ROOT / "pipeline" / "PL_Master_Full_Load.json").read_text(encoding="utf-8"))
    child = json.loads((ADF_ROOT / "pipeline" / "PL_Copy_SqlTable_To_ADLS.json").read_text(encoding="utf-8"))
    lookup = _child_acts(master)["Lookup_Config"]["typeProperties"]
    copy = _child_acts(child)["Copy_Table"]
    assert lookup["source"]["type"] == "AzureSqlSource"
    assert lookup["source"]["sqlReaderStoredProcedureName"] == "[dbo].[usp_ETL_GetActiveTables]"
    assert lookup["dataset"]["referenceName"] == "DS_AzureSQL_Metadata"
    assert copy["typeProperties"]["source"]["type"] == "AzureSqlSource"
    assert copy["inputs"][0]["referenceName"] == "DS_AzureSQL_Source"
    assert copy["outputs"][0]["referenceName"] == "DS_AzureADLS_FullLoad"
    for name in ("DS_AzureSQL_Source", "DS_AzureSQL_Metadata"):
        dataset = json.loads((ADF_ROOT / "dataset" / f"{name}.json").read_text(encoding="utf-8"))
        assert dataset["properties"]["type"] == "AzureSqlTable"
        assert dataset["properties"]["linkedServiceName"]["referenceName"] == name.replace("DS_", "LS_")
    sink = json.loads((ADF_ROOT / "dataset" / "DS_AzureADLS_FullLoad.json").read_text(encoding="utf-8"))
    assert sink["properties"]["linkedServiceName"]["referenceName"] == "LS_AzureADLS_FullLoad"
    for name in ("Log_Success", "Log_Failure"):
        activity = _child_acts(child)[name]
        assert activity["type"] == "SqlServerStoredProcedure"
        assert activity["linkedServiceName"]["referenceName"] == "LS_AzureSQL_Metadata"
        assert activity["typeProperties"]["storedProcedureName"] == "[dbo].[usp_ETL_LogCopyResult]"


def test_copy_run_path_is_unique_and_audit_keeps_correlation():
    master = json.loads((ADF_ROOT / "pipeline" / "PL_Master_Full_Load.json").read_text(encoding="utf-8"))
    child = json.loads((ADF_ROOT / "pipeline" / "PL_Copy_SqlTable_To_ADLS.json").read_text(encoding="utf-8"))
    activities = _child_acts(child)
    path = activities["Set_TargetFolderPath"]["typeProperties"]["value"]["value"]
    assert "pipeline().RunId" in path
    assert "pipeline().parameters.MasterRunId" not in path
    passed = _child_acts(master)["ForEach_Table"]["typeProperties"]["activities"][0]["typeProperties"]["parameters"]
    assert passed["MasterRunId"]["value"] == "@pipeline().RunId"
    for name in ("Log_Success", "Log_Failure"):
        params = activities[name]["typeProperties"]["storedProcedureParameters"]
        assert params["MasterRunID"]["value"]["value"] == "@pipeline().parameters.MasterRunId"
        assert params["RunID"]["value"]["value"] == "@pipeline().RunId"
        assert "variables('TargetFolderPath')" in params["TargetPath"]["value"]["value"]
    assert activities["Log_Success"]["dependsOn"][0]["dependencyConditions"] == ["Succeeded"]
    assert activities["Log_Failure"]["dependsOn"][0]["dependencyConditions"] == ["Failed"]
    assert activities["Fail_Copy"]["dependsOn"][0]["activity"] == "Log_Failure"


BREAKAGES = {
    "unknown dataset reference": (
        "pipeline/PL_Copy_SqlTable_To_ADLS.json",
        lambda d: _child_acts(d)["Copy_Table"]["outputs"][0].update(referenceName="DS_Missing"),
        "not found",
    ),
    "missing required dataset parameter": (
        "pipeline/PL_Copy_SqlTable_To_ADLS.json",
        lambda d: _child_acts(d)["Copy_Table"]["outputs"][0]["parameters"].pop("FileName"),
        "required dataset parameter 'FileName'",
    ),
    "activity output used without dependency": (
        "pipeline/PL_Copy_SqlTable_To_ADLS.json",
        lambda d: _child_acts(d)["Log_Success"].update(dependsOn=[]),
        "not upstream",
    ),
    "undeclared pipeline parameter": (
        "pipeline/PL_Copy_SqlTable_To_ADLS.json",
        lambda d: d["properties"]["parameters"].pop("MasterRunId"),
        "undeclared pipeline parameter 'MasterRunId'",
    ),
    "child pipeline parameter not passed": (
        "pipeline/PL_Master_Full_Load.json",
        lambda d: d["properties"]["activities"][2]["typeProperties"]["activities"][0]
        ["typeProperties"]["parameters"].pop("SourceTable"),
        "required pipeline parameter 'SourceTable'",
    ),
    "unknown stored procedure parameter": (
        "pipeline/PL_Copy_SqlTable_To_ADLS.json",
        lambda d: _child_acts(d)["Log_Success"]["typeProperties"]["storedProcedureParameters"]
        .update(Bogus={"value": "x", "type": "String"}),
        "no parameter @bogus",
    ),
    "inline password": (
        "linkedService/LS_AzureSQL_Source.json",
        lambda d: d["properties"]["typeProperties"].update(password="P@ssw0rd!"),
        "inline secret",
    ),
    "credential in connection string": (
        "linkedService/LS_AzureSQL_Metadata.json",
        lambda d: d["properties"]["typeProperties"].update(connectionString="Server=x;Password=abc123;"),
        "embedded credential",
    ),
    "unbalanced expression": (
        "pipeline/PL_Copy_SqlTable_To_ADLS.json",
        lambda d: _child_acts(d)["Set_TargetFolderPath"]["typeProperties"]["value"]
        .update(value="@concat(pipeline().parameters.TargetFolder, '/x'"),
        "unbalanced",
    ),
    "name differs from file name": (
        "dataset/DS_AzureADLS_FullLoad.json",
        lambda d: d.update(name="DS_AzureADLS_FullLoad2"),
        "must equal file name",
    ),
}


@pytest.mark.parametrize("case", sorted(BREAKAGES))
def test_validator_rejects_broken_definitions(tmp_path, case):
    rel, mutate, expected = BREAKAGES[case]
    root = _copy(tmp_path)
    _edit(root, rel, mutate)
    errors = validate_adf.validate(root).errors
    assert any(expected in e for e in errors), errors


def test_validator_rejects_missing_procedure(tmp_path):
    root = _copy(tmp_path)
    (root / "sql" / "04_full_load_framework.sql").unlink()
    errors = validate_adf.validate(root).errors
    assert any("usp_ETL_GetActiveTables" in e and "not defined" in e for e in errors), errors
