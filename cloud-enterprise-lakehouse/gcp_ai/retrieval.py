"""Read-only sparse-vector retrieval over the verified, allowlisted portfolio corpus."""
from pathlib import Path
import re

ROOT=Path(__file__).resolve().parents[1]
FILES=('docs/GCP_MIGRATION.md','docs/GCP_RELEASE.md','docs/FINAL_MULTICLOUD_RELEASE.md',
       'docs/evidence/cloud/acceptance.json','docs/evidence/gcp/iceberg.json',
       'docs/evidence/gcp/dataproc-local.json','docs/evidence/gcp/migration-demo.json',
       'docs/MULTI_CLOUD.md','docs/LAKEHOUSE.md','docs/ARCHITECTURE.md')


def chunks(root=ROOT):
    result=[]
    for file in FILES:
        path=Path(root)/file
        if not path.is_file():continue
        data=path.read_text(encoding='utf-8')
        for i,part in enumerate(re.split(r'\n\s*\n',data)):
            if len(part.strip())<20:continue
            # Fixed-size chunk boundaries; no unbounded context or arbitrary path access.
            for j in range(0,len(part),1000):
                result.append({'source':file,'chunk':f'{i+1}.{j//1000+1}','text':part[j:j+1000].strip()})
    return result


def retrieve(query,k=3,root=ROOT):
    from sklearn.feature_extraction.text import TfidfVectorizer
    if not isinstance(query,str) or not query.strip() or len(query)>500:raise ValueError('Question must be 1–500 characters')
    k=max(1,min(int(k),4))
    corpus=chunks(root)
    if not corpus:return []
    vectorizer=TfidfVectorizer(stop_words='english',ngram_range=(1,2),sublinear_tf=True)
    matrix=vectorizer.fit_transform([item['text'] for item in corpus])
    scores=(matrix@vectorizer.transform([query]).T).toarray().ravel()
    indexes=scores.argsort()[::-1][:k]
    return [{**corpus[i],'similarity':round(float(scores[i]),4)} for i in indexes if scores[i]>=0.06]


def retrieve_evidence(question:str)->dict:
    """Retrieve up to three relevant project evidence chunks; no SQL or mutations."""
    matches=retrieve(question)
    return {'status':'grounded' if matches else 'insufficient_evidence','evidence':matches}
