## Scope and search limitations

The three supplied papers evaluate retrieval-augmented generation (RAG) from different angles and in different domains, and together show a mix of benchmark-based comparison, human–LLM hybrid annotation, statistical correction, and task-specific quality metrics. The limited set of supplied abstracts and excerpts does not cover the full field; no claim of exhaustive coverage is made. The search budget was not exhausted.

## Relevant papers

Zoust et al. propose T-RAG for table-corpora retrieval and a MultiTableQA benchmark containing 57,193 tables and 23,758 questions across three task types from real-world scenarios. Evaluation is a holistic comparison across table retrieval, RAG, and table-to-graph representation-learning methods, reporting accuracy, recall, and running time; the paper also assesses LLM inference upgrades under T-RAG [2504.01346v4]. Only abstract-level evidence was supplied, so benchmark construction and metric definitions remain unclear.

Martinon et al. evaluate a production RAG assistant for investment-fund due diligence using a protocol that combines human annotations with LLM-Judge annotations. It targets failure modes including hallucinations, off-topic responses, failed citations, abstentions, language errors, and stochastic answers, and reports using Prediction-Powered Inference (PPI)-inspired methods to obtain statistically guaranteed performance estimates [2507.21753v1].

Kim and Min introduce QA-RAG for pharmaceutical regulatory compliance and report that it outperformed conventional RAG and other baselines in accuracy. The supplied text describes evaluating fine-tuned LLMs with BertScore precision, recall, and F1 on FDA regulatory Q&A data [2402.01717v1].

## Shared findings and differences

The papers agree that RAG reliability cannot be captured by a single accuracy number alone. Martinon et al. make this explicit by converting failure modes into separate metrics: response-level language correctness, response rate and citations measured programmatically, plus sentence-level citation functionality, relevance and truthfulness labeled by humans or an LLM-Judge [2507.21753v1]. Similarly, Kim and Min evaluate answer quality with BertScore precision, recall, and F1 against reference answers, and report that fine-tuned ChatGPT-3.5 Turbo ranked highest among the compared models [2402.01717v1]. Zou et al. instead benchmark end-to-end retrieval-and-answer performance, reporting accuracy, recall, and running time across method families [2504.01346v4].

They also differ in evaluation strategy. Zou et al. rely on a purpose-built benchmark for multi-table retrieval [2504.01346v4]. Martinon et al. evaluate a deployed industrial system with 20 repeated responses per question to account for stochasticity, sentence-level splitting, and stratified sampling for human review within an annotation budget [2507.21753v1]. Kim and Min use comparative experiments against baselines, including conventional RAG, together with a comparison of rerankers and the final answer agent [2402.01717v1].

## Evidence limitations

Evidence is partial for all three. For Zou et al., only abstract-level evidence was supplied, so benchmark construction and metric definitions are not available in detail [2504.01346v4]. For Martinon et al., the supplied excerpt truncates the PPI section and later implementation details, and partial answers and boilerplate language are explicitly not evaluated [2507.21753v1]. For Kim and Min, the excerpt ends at the start of the evaluation-metric section, so the complete comparative results, dataset construction for the main QA-RAG evaluation, and exact baseline comparisons are unavailable [2402.01717v1].

## References

- [2504.01346v4] RAG over Tables: Hierarchical Memory Index, Multi-Stage Retrieval, and Benchmarking — Jiaru Zou, Dongqi Fu, Sirui Chen, Xinrui He, Zihao Li, Yada Zhu, Jiawei Han, Jingrui He. Abstract only. https://arxiv.org/pdf/2504.01346v4
- [2507.21753v1] Towards a rigorous evaluation of RAG systems: the challenge of due diligence — Grégoire Martinon, Alexandra Lorenzo de Brionne, Jérôme Bohard, Antoine Lojou, Damien Hervault, Nicolas J-B. Brunel. PDF excerpt. https://arxiv.org/pdf/2507.21753v1
- [2402.01717v1] From RAG to QA-RAG: Integrating Generative AI for Pharmaceutical Regulatory Compliance Process — Jaewoong Kim, Moohong Min. PDF excerpt. https://arxiv.org/pdf/2402.01717v1
