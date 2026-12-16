"""Offline ADK routing and Vertex embedding-request contract smoke tests."""
import asyncio,json
from types import SimpleNamespace
from unittest.mock import MagicMock
from gcp_ai.adk_agent import ask
from gcp_ai.vertex_vectors import rerank

def main():
    result=asyncio.run(ask('How many booked orders and what revenue were reconciled?'))
    assert 'retrieve_evidence' in result['tools'] and '9,502' in result['answer']
    client=MagicMock()
    client.models.embed_content.side_effect=[SimpleNamespace(embeddings=[SimpleNamespace(values=v)]) for v in ([1,0],[0,1],[1,0])]
    found=rerank(client,'example-model','booked sales',[
        {'text':'unrelated','source':'a','chunk':'1','similarity':0.2},
        {'text':'booked sales','source':'b','chunk':'1','similarity':0.3}])
    assert found['evidence'][0]['source']=='b'
    assert [c.kwargs['config'].task_type for c in client.models.embed_content.call_args_list]==['RETRIEVAL_QUERY','RETRIEVAL_DOCUMENT','RETRIEVAL_DOCUMENT']
    print(json.dumps({'actual_local_adk_tool_call':True,'vertex_embedding_sdk_contract_with_test_double':True,'live_vertex':False,'result':result},indent=2))
if __name__=='__main__':main()
