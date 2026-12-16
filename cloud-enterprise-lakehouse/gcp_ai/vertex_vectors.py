"""Optional opt-in Vertex dense-vector reranking over a bounded local shortlist."""
import math
from gcp_ai.retrieval import retrieve

def cosine(left,right):
    if not left or len(left)!=len(right):raise ValueError('Incompatible embedding dimensions')
    if not all(math.isfinite(float(x)) for x in [*left,*right]):raise ValueError('Non-finite embedding')
    denominator=math.sqrt(sum(x*x for x in left))*math.sqrt(sum(x*x for x in right))
    if denominator==0:raise ValueError('Zero embedding')
    return sum(x*y for x,y in zip(left,right))/denominator

def rerank(client,model,question,shortlist=None):
    from google.genai import types
    candidates=retrieve(question,k=4) if shortlist is None else shortlist[:4]
    if not candidates:return {'status':'insufficient_evidence','evidence':[]}
    def embed(text,task):
        response=client.models.embed_content(model=model,contents=text,config=types.EmbedContentConfig(task_type=task))
        return list(response.embeddings[0].values)
    query=embed(question,'RETRIEVAL_QUERY')
    scored=[]
    for entry in candidates:
        vector=embed(entry['text'],'RETRIEVAL_DOCUMENT')
        scored.append({**entry,'dense_similarity':round(cosine(query,vector),4)})
    return {'status':'grounded','evidence':sorted(scored,key=lambda item:item['dense_similarity'],reverse=True)[:3]}
