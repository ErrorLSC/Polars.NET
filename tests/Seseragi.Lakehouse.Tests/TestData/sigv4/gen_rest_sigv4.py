"""Expected SigV4 Authorization headers of Iceberg REST requests, from botocore's SigV4Auth as pyiceberg's
SigV4Adapter signs them (botocore 1.40; params from the URL's query as pyiceberg passes them; a fixed time).

Run: ~/.cache/seseragi/iceberg-venv/bin/python -I gen_rest_sigv4.py
Prints one line per case: name, then the Authorization header. RestSigV4Tests holds the output.
"""
import datetime
import hashlib
from urllib import parse

import botocore.auth
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

botocore.auth.get_current_datetime = lambda: datetime.datetime(2026, 11, 29, 12, 34, 56)

CASES = [
    # name, method, url, headers, body, service, region, token
    ("config", "GET", "https://glue.us-east-1.amazonaws.com/iceberg/v1/config?warehouse=s3%3A%2F%2Fwh%2Fa%20b",
     {"Accept": "application/json"}, b"", "glue", "us-east-1", None),
    ("create", "POST", "http://rest.test:8181/v1/namespaces",
     {"Accept": "application/json", "Content-Type": "application/json; charset=utf-8",
      "Idempotency-Key": "0190f1e2-79b0-7cc3-98c4-dc0c0c07398f"},
     b'{"namespace":["sales","eu"],"properties":{"owner":"x"}}', "execute-api", "eu-west-1", "SESSIONTOKEN/abc+def="),
    ("escaped", "GET", "https://rest.example.com/v1/cat%2Fone/namespaces/a%1Fb/tables?pageToken=p%2F2&parent=x%1Fy&a=%7E",
     {"Accept": "application/json"}, b"", "s3tables", "us-west-2", None),
    ("drop", "DELETE", "https://rest.example.com/v1/namespaces/sales/tables/t%20u?purgeRequested=true",
     {"Accept": "application/json", "X-Iceberg-Access-Delegation": "vended-credentials"}, b"", "glue", "ap-northeast-1", "T"),
]

for name, method, url, headers, body, service, region, token in CASES:
    base = url.split("?")[0]
    params = dict(parse.parse_qsl(parse.urlsplit(url).query))
    headers = dict(headers)
    headers["x-amz-content-sha256"] = hashlib.sha256(body).hexdigest()
    request = AWSRequest(method=method, url=base, params=params, data=body, headers=headers)
    SigV4Auth(Credentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", token), service, region).add_auth(request)
    print(name, request.headers["Authorization"])
