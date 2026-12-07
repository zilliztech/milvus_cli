"""Integration tests for search and query commands."""
import csv
import json
import os
from typing import Any, Dict, List
from unittest.mock import Mock, patch

import pytest
from click.testing import CliRunner

from milvus_cli.scripts.data_client_cli import search


@pytest.mark.parametrize(
    ("index_type", "index_answers", "expected_params"),
    [
        ("FLAT", [], {"metric_type": "L2"}),
        ("IVF_FLAT", ["7"], {"metric_type": "L2", "params": {"nprobe": 7}}),
    ],
)
def test_interactive_search_uses_index_metric(
    cli_runner: CliRunner,
    index_type: str,
    index_answers: List[str],
    expected_params: Dict[str, Any],
) -> None:
    """Use the index metric and prompt only for its search parameters."""
    client = Mock()
    client.collection.list_collections.return_value = ["products"]
    client.collection.list_field_names.return_value = ["embedding"]
    client.collection.list_fields_info.return_value = [
        {"name": "embedding", "type": "FLOAT_VECTOR", "isFunctionOut": False}
    ]
    client.index.list_indexes.return_value = [
        {"field_name": "embedding", "index_type": index_type, "metric_type": "L2"}
    ]
    client.data.search.return_value = []

    answers = [
        "products", "embedding", "[0.1, 0.2]", *index_answers, "", -1, 2, "", "", "", 0
    ]
    with patch("click.prompt", side_effect=answers) as prompt:
        result = cli_runner.invoke(search, obj=client)

    prompts = [call.args[0] for call in prompt.call_args_list]
    assert "Search parameter metric_type's value" not in prompts
    assert result.exit_code == 0, result.output
    client.data.search.assert_called_once()
    assert client.data.search.call_args.args[1]["param"] == expected_params


class TestSearchQuery:
    """Test search and query commands."""

    @pytest.fixture
    def searchable_collection(self, run_connected, unique_name):
        """Create a collection with data for search tests."""
        coll_name = f"coll_{unique_name}"
        schema = {
            "collection_name": coll_name,
            "auto_id": False,
            "fields": [
                {"name": "id", "type": "INT64", "is_primary": True},
                {"name": "embedding", "type": "FLOAT_VECTOR", "dim": 4},
            ],
        }
        schema_file = f"/tmp/{coll_name}_schema.json"
        with open(schema_file, "w") as f:
            json.dump(schema, f)

        output, code = run_connected(f"create collection --schema-file {schema_file}")
        if code != 0:
            try:
                os.remove(schema_file)
            except OSError:
                pass
            pytest.skip(f"Failed to create collection: {output}")

        # Create index
        output, code = run_connected(
            f"create index -c {coll_name} -f embedding -t FLAT -m L2"
        )
        assert code == 0, output

        # Insert data (CSV for insert file)
        data_file = f"/tmp/{coll_name}_data.csv"
        with open(data_file, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["id", "embedding"])
            for i in range(10):
                vec = [
                    float(i) * 0.1,
                    float(i) * 0.2,
                    float(i) * 0.3,
                    float(i) * 0.4,
                ]
                w.writerow([i, json.dumps(vec)])

        output, code = run_connected(f"insert file -c {coll_name} {data_file}")
        assert code == 0, output
        run_connected(f"flush -c {coll_name}")
        run_connected(f"load collection -c {coll_name}")

        yield coll_name

        run_connected(f"release collection -c {coll_name}")
        run_connected(f"delete collection -c {coll_name} --yes")
        try:
            os.remove(schema_file)
            os.remove(data_file)
        except OSError:
            pass

    def test_search(self, searchable_collection, run_connected):
        """Test search command (non-interactive flags)."""
        coll = searchable_collection

        output, code = run_connected(
            f'search -c {coll} -f embedding -v "[0.1, 0.2, 0.3, 0.4]" -l 5'
        )
        assert code == 0, output

    def test_query(self, searchable_collection, run_connected):
        """Test query command (non-interactive flags)."""
        coll = searchable_collection

        output, code = run_connected(f"query -c {coll} -e 'id < 5'")
        assert code == 0, output
