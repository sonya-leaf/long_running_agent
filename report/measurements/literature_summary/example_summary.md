### Scope and search limitations

The three supplied papers address RAG evaluation in different domains: cross-table question answering, industrial investment due diligence, and pharmaceutical regulatory compliance. The evidence is limited to abstracts plus partial full texts; evaluation details that are not visible in those portions are not inferred. Coverage is limited to the supplied papers, and the search budget was not exhausted.

### Relevant papers

**Cross-table RAG:** Zou et al. introduce T-RAG and the MultiTableQA benchmark, described as containing 57,193 tables and 23,758 questions across three task types [2504.01346v4]. The evaluation compares table-retrieval methods, RAG methods, and table-to-graph representation-learning methods using accuracy, recall, and running time [2504.01346v4]. It also tests T-RAG with different LLM backbones [2504.01346v4]. The abstract reports leading accuracy, recall, and running-time performance for T-RAG [2504.01346v4]. The visible full text confirms the benchmark size and comparison scope but does not provide the detailed numerical results [2504.01346v4].

**Industrial RAG reliability:** Martinon et al. evaluate a RAG system used for investment-fund due diligence [2507.21753v1]. They propose a hybrid annotation protocol combining human annotations with LLM-Judge annotations to identify failures including hallucinations, off-topic answers, failed citations, and abstentions; inspired by Prediction Powered Inference, the protocol aims to provide performance measurements with statistical guarantees [2507.21753v1]. The abstract reports the protocol and dataset but no detailed numerical results [2507.21753v1]. The visible full text describes sentence-level annotation for hallucinations and functional citations, answer-level annotation for relevance, programmatic measures such as response-language and citation checks, and multiple generations per question to account for stochastic outputs [2507.21753v1].

**Domain-specific RAG accuracy:** Kim and Min evaluate QA-RAG for pharmaceutical regulatory compliance [2402.01717v1]. The abstract states that QA-RAG outperformed all reported baselines, including conventional RAG methods, in accuracy [2402.01717v1]. The abstract does not specify the complete evaluation metrics, dataset construction, or detailed baseline set [2402.01717v1]. The visible full text describes an evaluation comparison, but its detailed results are not fully included in the supplied excerpt [2402.01717v1].

### Shared findings and differences

All three papers evaluate RAG in application-specific settings rather than presenting one universal evaluation procedure [2504.01346v4] [2507.21753v1] [2402.01717v1]. Two papers emphasize comparative system performance: T-RAG is evaluated across retrieval and generation paradigms with accuracy, recall, and runtime [2504.01346v4], while QA-RAG is compared with baselines using accuracy [2402.01717v1]. The due-diligence study instead emphasizes identifying distinct failure modes and combining scalable LLM judging with human annotation for statistically supported estimates [2507.21753v1]. Thus, the supplied evidence shows evaluation ranging from benchmark-level task performance to reliability-focused industrial auditing, without establishing a common metric set across domains.

### Evidence limitations

The due-diligence paper is available only at abstract level for its reported findings in this summary; its abstract does not give detailed numerical results [2507.21753v1]. The pharmaceutical paper’s abstract reports comparative accuracy but omits detailed metrics and dataset information [2402.01717v1]. The table-RAG paper supplies benchmark scale and comparison categories, but the supplied text does not include complete numerical results [2504.01346v4]. Consequently, direct quantitative comparison across the three studies is not supported by the supplied evidence.

## References

- [2504.01346v4] RAG over Tables: Hierarchical Memory Index, Multi-Stage Retrieval, and Benchmarking — Jiaru Zou, Dongqi Fu, Sirui Chen, Xinrui He, Zihao Li, Yada Zhu, Jiawei Han, Jingrui He: https://arxiv.org/pdf/2504.01346v4
- [2507.21753v1] Towards a rigorous evaluation of RAG systems: the challenge of due diligence — Grégoire Martinon, Alexandra Lorenzo de Brionne, Jérôme Bohard, Antoine Lojou, Damien Hervault, Nicolas J-B. Brunel: https://arxiv.org/pdf/2507.21753v1
- [2402.01717v1] From RAG to QA-RAG: Integrating Generative AI for Pharmaceutical Regulatory Compliance Process — Jaewoong Kim, Moohong Min: https://arxiv.org/pdf/2402.01717v1
