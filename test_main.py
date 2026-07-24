from unittest.mock import patch
from fastapi.testclient import TestClient
from main import app

client = TestClient(app)

def test_health_check():
    """Verify endpoint availability."""
    response = client.get("/revenue")
    assert response.status_code in [200, 422]

def test_invalid_date_range():
    """Verify bad date range validation returns HTTP 400."""
    response = client.get("/revenue?start_date=2026-08-01&end_date=2026-07-01")
    assert response.status_code == 400
    assert "Invalid date range" in response.json()["detail"]

@patch("main.execute_sql")
def test_ask_endpoint_success(mock_execute):
    """Verify natural language /ask endpoint returns generated SQL and results."""
    mock_execute.return_value = [{"region": "EU", "total_revenue": 500000.0}]
    response = client.get("/ask?question=What is the best region?")
    assert response.status_code == 200
    data = response.json()
    assert "generated_sql" in data
    assert data["result"][0]["region"] == "EU"