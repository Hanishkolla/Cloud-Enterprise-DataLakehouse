"""Run authenticated smoke checks against the live API and compiled React bundle."""
import json
import os
import urllib.request
import urllib.error
from html.parser import HTMLParser

class Assets(HTMLParser):
    def __init__(self):
        super().__init__()
        self.paths = []
    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == 'script' and attrs.get('src'):
            self.paths.append(attrs['src'])
        if tag == 'link' and attrs.get('rel') == 'stylesheet':
            self.paths.append(attrs['href'])

def run(base, token):
    def call(path, body=None, auth=True):
        headers = {'Authorization': f'Bearer {token}'} if auth else {}
        data = None
        if body is not None:
            headers['Content-Type'] = 'application/json'
            data = json.dumps(body).encode()
        request = urllib.request.Request(base + path, headers=headers, data=data)
        with urllib.request.urlopen(request, timeout=20) as response:
            return response.read()
    checks = {}
    assert json.loads(call('/health'))['status'] == 'ok'
    checks['health'] = True
    assert json.loads(call('/ready'))['warehouse'] == 'reachable'
    checks['warehouse readiness'] = True
    assets = Assets()
    assets.feed(call('/').decode())
    assert assets.paths, 'React assets missing'
    for path in assets.paths:
        assert path.startswith('/assets/') and len(call(path)) > 0
    checks['react assets served'] = True
    try:
        call('/api/reports/executive', auth=False)
        raise AssertionError('Unauthenticated request accepted')
    except urllib.error.HTTPError as exc:
        assert exc.code == 401
    checks['unauthenticated denied'] = True
    for name in ('executive','sales','customers','operations','observability'):
        report = json.loads(call('/api/reports/' + name))
        assert report['columns'] and report['rows'], name
        checks[name] = len(report['rows'])
    assert json.loads(call('/api/lineage'))['edges']
    checks['lineage'] = True
    assert isinstance(json.loads(call('/api/jobs'))['jobs'], list)
    checks['jobs'] = True
    response = json.loads(call('/api/copilot', {'question':'Show total revenue'}))
    assert response['rows'], response
    checks['copilot'] = True
    return checks

if __name__ == '__main__':
    print(json.dumps(run(os.getenv('API_URL','http://127.0.0.1:8000'),os.environ['PORTFOLIO_ENGINEER_TOKEN']), indent=2))
