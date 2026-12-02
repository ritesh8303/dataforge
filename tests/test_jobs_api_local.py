import os
import json
import sys
from unittest.mock import patch, MagicMock

# Add src to python path
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "src"))

# Set dummy environment variable before import
os.environ["GOLD_BUCKET"] = "test-gold-bucket"

from jobs_api import lambda_handler

# Sample mock CSV data matching DataForge Gold format with new columns
MOCK_CSV = """job_id,title,company,location,tags,is_remote,date_added,job_types,work_style,language_requirement
1,Senior Data Scientist,Tech Corp,Munich,AI / ML,false,2026-06-01,full_time,onsite,english_only
2,Data Engineer,Data Corp,Berlin,"Junior / Entry Level,Data Engineering",true,2026-06-02,full_time,remote,english_only
3,Working Student - Data Analyst,AI Analytics,Hamburg,"Working Student,Analytics / BI",false,2026-06-02,part_time,hybrid,german_required
4,Intern Data Analyst,BI Corp,Cologne,"Internship,Analytics / BI",true,2026-06-02,internship,remote,english_only
5,Master Thesis - Deep Learning,Research Lab,Munich,"Master Thesis,AI / ML",false,2026-06-02,thesis,hybrid,german_required
"""


@patch("jobs_api.s3")
def test_jobs_api_filters(mock_s3):
    # Setup mock S3 response
    mock_obj = MagicMock()
    mock_obj["Body"].read.return_value = MOCK_CSV.encode("utf-8")
    mock_s3.get_object.return_value = mock_obj

    # Test 1: No filters (should return all 5 jobs)
    event = {"queryStringParameters": {}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 5

    # Test 2: Search "junior" in tags (should return job 2)
    # Note: job 2 doesn't have "junior" in title, only in tags
    event = {"queryStringParameters": {"search": "junior"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 1
    assert body["jobs"][0]["job_id"] == "2"

    # Test 3: Filter by experience=junior
    event = {"queryStringParameters": {"experience": "junior"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 1
    assert body["jobs"][0]["job_id"] == "2"

    # Test 4: Filter by experience=student
    event = {"queryStringParameters": {"experience": "student"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 1
    assert body["jobs"][0]["job_id"] == "3"

    # Test 5: Filter by experience=intern
    event = {"queryStringParameters": {"experience": "intern"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 1
    assert body["jobs"][0]["job_id"] == "4"

    # Test 6: Filter by experience=thesis
    event = {"queryStringParameters": {"experience": "thesis"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 1
    assert body["jobs"][0]["job_id"] == "5"

    # Test 7: Filter by work_style=remote (jobs 2 and 4)
    event = {"queryStringParameters": {"work_style": "remote"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 2
    assert {j["job_id"] for j in body["jobs"]} == {"2", "4"}

    # Test 8: Filter by work_style=hybrid (jobs 3 and 5)
    event = {"queryStringParameters": {"work_style": "hybrid"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 2
    assert {j["job_id"] for j in body["jobs"]} == {"3", "5"}

    # Test 9: Filter by language_req=english_only (jobs 1, 2, 4)
    event = {"queryStringParameters": {"language_req": "english_only"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 3
    assert {j["job_id"] for j in body["jobs"]} == {"1", "2", "4"}

    # Test 10: Filter by language_req=german_required (jobs 3, 5)
    event = {"queryStringParameters": {"language_req": "german_required"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 2
    assert {j["job_id"] for j in body["jobs"]} == {"3", "5"}

    # Test 11: Legacy remote=true uses work_style taxonomy (jobs 2 and 4 are remote)
    event = {"queryStringParameters": {"remote": "true"}}
    res = lambda_handler(event, None)
    body = json.loads(res["body"])
    assert len(body["jobs"]) == 2
    assert {j["job_id"] for j in body["jobs"]} == {"2", "4"}

    # Test 12: Limit cap — request 12000, applied 2000, no error
    event = {"queryStringParameters": {"limit": "12000"}}
    res = lambda_handler(event, None)
    assert res["statusCode"] == 200
    body = json.loads(res["body"])
    assert body["kpis"]["requested_limit"] == 12000
    assert body["kpis"]["applied_limit"] == 2000
    assert len(body["jobs"]) == 5

    print("All jobs API filter tests passed successfully!")


if __name__ == "__main__":
    test_jobs_api_filters()


@patch("jobs_api.MAX_BODY_BYTES", 1500)
@patch("jobs_api.s3")
def test_jobs_api_caps_response_size(mock_s3):
    """Large pages are trimmed to stay under the Lambda payload limit."""
    mock_obj = MagicMock()
    mock_obj["Body"].read.return_value = MOCK_CSV.encode("utf-8")
    mock_s3.get_object.return_value = mock_obj

    res = lambda_handler({"queryStringParameters": {"limit": "2000"}}, None)
    assert res["statusCode"] == 200
    assert len(res["body"].encode("utf-8")) <= 1500
    body = json.loads(res["body"])
    assert 1 <= len(body["jobs"]) < 5
    assert body["kpis"]["truncated"] is True
    assert body["kpis"]["size_capped"] is True
    assert body["kpis"]["returned"] == len(body["jobs"])

    # The next page continues where the trimmed page stopped.
    nxt = lambda_handler(
        {"queryStringParameters": {"limit": "2000", "offset": str(len(body["jobs"]))}}, None
    )
    ids = [j["job_id"] for j in body["jobs"]] + [j["job_id"] for j in json.loads(nxt["body"])["jobs"]]
    assert len(set(ids)) == len(ids)
