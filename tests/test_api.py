
"""Tests de la communication avec Open-Meteo."""

from unittest.mock import Mock, patch

import pytest
import requests

from common.api import request_json


@pytest.mark.parametrize("status_code", [429, 500, 503])
def test_retry_http_error(status_code):
    """Verifie les nouvelles tentatives sur erreur temporaire."""

    failed_response = Mock()
    failed_response.status_code = status_code

    failed_response.raise_for_status.side_effect = (
        requests.HTTPError(response=failed_response)
    )

    successful_response = Mock()
    successful_response.json.return_value = {"success": True}

    with patch(
        "common.api.requests.get",
        side_effect=[failed_response, successful_response],
    ) as mock_get:

        with patch("common.api.time.sleep") as mock_sleep:

            result = request_json(
                "https://example.com",
                {},
            )

    assert result == {"success": True}
    assert mock_get.call_count == 2
    mock_sleep.assert_called_once_with(2)
