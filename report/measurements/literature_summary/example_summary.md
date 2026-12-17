### Scope and search limitations

Three relevant papers are available, each with abstract-level evidence and partial full text; none is available in full here. No search-budget exhaustion was flagged.

### Relevant papers

Zou et al. evaluate RAG over table corpora by introducing the T-RAG framework and the MultiTableQA benchmark, which contains 57,193 tables and 23,758 questions across table-based fact verification, single-hop table QA, and multi-hop table QA [2504.01346v4]. They compare table-retrieval methods, RAG methods, and table-to-graph representation-learning methods using accuracy, recall, and running time, and also assess inference-ability gains across several LLMs [2504.01346v4]. The paper reports that T-RAG leads on these measures, but the supplied text does not contain the complete experimental tables or metric definitions, so the numerical claims cannot be independently verified here [2504.01346v4].

Martinon et al. evaluate a production RAG system used for investment due diligence, generating 20 responses per question for 121 questions across 300 documents [2507.21753v1]. They classify failures including hallucinations, off-topic answers, failed citations, abstentions, and incorrect language, and combine human annotations with LLM-Judge annotations in a protocol inspired by Prediction-Powered Inference to obtain precise performance measurements with statistical guarantees [2507.21753v1]. The visible text describes programmatic metrics for deterministic properties such as language and citation validity, while relevance and veracity require annotation; it does not provide the complete PPI procedure or all statistical outcomes [2507.21753v1].

Kim and Min evaluate QA-RAG for pharmaceutical regulatory compliance through comparative experiments and report improved accuracy over conventional RAG and other baselines [2402.01717v1]. Their visible method uses 1,404 FDA and ICH guideline documents, dual-track retrieval from the query and a fine-tuned LLM answer, BGE reranking, and few-shot final generation [2402.01717v1]. They also report BertScore precision, recall, and F1 for fine-tuned and standard LLMs; the comparative QA-RAG results and metric definitions are truncated in the supplied text [2402.01717v1].

### Shared findings and differences

All three papers evaluate RAG by comparing system outputs against task-specific or annotation-based criteria, but they target different objects: table retrieval and downstream question answering [2504.01346v4], industrial reliability and failure modes [2507.21753v1], and domain-specific regulatory answer accuracy [2402.01717v1]. The table-QA study combines retrieval-focused metrics such as recall with answer accuracy and runtime [2504.01346v4], whereas the due-diligence study emphasizes failure identification and statistical guarantees from mixed human and LLM judgments [2507.21753v1]. The pharmaceutical study relies on comparative accuracy and BertScore-style generation metrics [2402.01717v1].

### Evidence limitations

The supplied material is abstract-only or partial for each paper, with truncated experimental sections. It therefore supports a description of evaluation approaches and reported claims, but not a complete comparison of numerical results or independent verification of the claimed statistical guarantees [2504.01346v4] [2507.21753v1] [2402.01717v1].

## References

- [2504.01346v4] RAG over Tables: Hierarchical Memory Index, Multi-Stage Retrieval, and Benchmarking — Jiaru Zou, Dongqi Fu, Sirui Chen, Xinrui He, Zihao Li, Yada Zhu, Jiawei Han, Jingrui He: https://arxiv.org/pdf/2504.01346v4
- [2507.21753v1] Towards a rigorous evaluation of RAG systems: the challenge of due diligence — Grégoire Martinon, Alexandra Lorenzo de Brionne, Jérôme Bohard, Antoine Lojou, Damien Hervault, Nicolas J-B. Brunel: https://arxiv.org/pdf/2507.21753v1
- [2402.01717v1] From RAG to QA-RAG: Integrating Generative AI for Pharmaceutical Regulatory Compliance Process — Jaewoong Kim, Moohong Min: https://arxiv.org/pdf/2402.01717v1
