## Scope and search limitations

This summary covers the four supplied papers, only one of which proposes a general RAG evaluation framework. Two others are domain-specific benchmarks, and one is an application paper with indirect evaluation relevance. No search budget exhaustion was flagged, so no evidence gaps are attributed to that. Coverage of the broader literature is not claimed to be exhaustive.

## Relevant papers

**Ragas [2309.15217v2]** proposes three reference-free, LLM-prompted metrics: Faithfulness (decomposing the answer into statements and checking each against the retrieved context), Answer Relevance (generating questions from the answer and comparing their embeddings to the original question), and Context Relevance (the ratio of extracted to total context sentences). It introduces WikiEval (50 Wikipedia pages with human annotations) and reports pairwise agreement with humans of 0.95 for Faithfulness, 0.78 for Answer Relevance, and 0.70 for Context Relevance, versus 0.72/0.52/0.63 for a GPT Score baseline and 0.54/0.40/0.52 for GPT Ranking [2309.15217v2]. This is the only paper here whose primary contribution is a general, ground-truth-free evaluation methodology.

**MIRAGE [2402.13178v2]** is a medical RAG benchmark of 7,663 questions drawn from five QA datasets, paired with the MedRAG toolkit (corpora, retrievers, LLMs). It evaluates 41 corpus–retriever–LLM combinations using accuracy on multiple-choice questions, reporting up to 18% improvement over chain-of-thought prompting and log-linear scaling with the number of retrieved snippets, plus "lost-in-the-middle" effects [2402.13178v2]. Evaluation is answer-accuracy based rather than reference-free generation-quality scoring.

**OmniEval [2412.13018v2]** is a financial-domain RAG benchmark organized as a 5-task × 16-topic matrix, with GPT-4-generated data plus human annotation (87.47% acceptance). It evaluates both retrieval and generation using rule-based metrics (ROUGE-L, MAP, MRR) and LLM-based metrics (accuracy, completeness, hallucination) from a fine-tuned Qwen2.5-7B evaluator reported at 74.4% accuracy, above prompting-based LLMs [2412.13018v2]. Contains 11.4k auto-generated and 1.7k human-annotated examples.

**Automated literature review [2411.18583v1]** applies RAG (GPT-3.5-TURBO-0125 over SciTLDR) to literature-review generation and compares it with spaCy and Simple T5 using ROUGE. GPT-3.5-turbo obtains the highest ROUGE-1 (0.364) versus T5 (0.268) and spaCy (0.257) [2411.18583v1]. It is indirectly relevant: it demonstrates a lexical-overlap evaluation for a RAG application but does not propose RAG evaluation methodology.

## Shared findings and differences

Three distinct evaluation paradigms appear. Ragas [2309.15217v2] targets reference-free, dimension-specific scoring (faithfulness, answer relevance, context relevance) using LLM prompting against a small human-annotated set. MIRAGE [2402.13178v2] and OmniEval [2412.13018v2] instead build domain benchmarks and compare system configurations, but differ in scoring: MIRAGE uses multiple-choice accuracy, whereas OmniEval evaluates retrieval and generation separately with combined rule-based and LLM-based metrics. The application paper [2411.18583v1] uses only ROUGE, a lexical-overlap measure that neither Ragas nor the benchmark papers rely on as their primary signal.

A common thread is reliance on LLMs as evaluators: Ragas prompts an LLM for all three metrics; OmniEval fine-tunes an LLM evaluator and reports it outperforming prompting; MIRAGE uses LLM answer selection under multiple-choice scoring. Two papers report LLM-based evaluators agreeing with or approaching human judgments [2309.15217v2, 2412.13018v2], though with different validation designs. The papers also share concern with hallucination/faithfulness: Ragas measures it directly, OmniEval includes a hallucination metric, and MIRAGE motivates RAG as hallucination mitigation [2309.15217v2, 2412.13018v2, 2402.13178v2].

## Evidence limitations

Evidence strength varies. Ragas is available as partial full text with results tables and a described dataset, but uses a single model (gpt-3.5-turbo-16k), a small 50-page dataset, and lower agreement on the two relevance dimensions [2309.15217v2]. MIRAGE evidence is abstract-level plus partial text; its evaluation is confined to multiple-choice medical QA accuracy, not generation-quality metrics [2402.13178v2]. OmniEval evidence is abstract-level plus partial text; it is finance-specific, and its LLM evaluator accuracy (74.4%) indicates substantial error remaining [2412.13018v2]. The literature-review paper is abstract-level and limited to one dataset and ROUGE metrics, so its evaluation is not a general methodology [2411.18583v1]. No paper here establishes that any single metric suite generalizes across domains; the domain benchmarks are explicitly domain-specific [2402.13178v2, 2412.13018v2].

## References

- [2309.15217v2] Ragas: Automated Evaluation of Retrieval Augmented Generation — Shahul Es, Jithin James, Luis Espinosa-Anke, Steven Schockaert: https://arxiv.org/pdf/2309.15217v2
- [2411.18583v1] Automated Literature Review Using NLP Techniques and LLM-Based Retrieval-Augmented Generation — Nurshat Fateh Ali, Md. Mahdi Mohtasim, Shakil Mosharrof, T. Gopi Krishna: https://arxiv.org/pdf/2411.18583v1
- [2402.13178v2] Benchmarking Retrieval-Augmented Generation for Medicine — Guangzhi Xiong, Qiao Jin, Zhiyong Lu, Aidong Zhang: https://arxiv.org/pdf/2402.13178v2
- [2412.13018v2] OmniEval: An Omnidirectional and Automatic RAG Evaluation Benchmark in Financial Domain — Shuting Wang, Jiejun Tan, Zhicheng Dou, Ji-Rong Wen: https://arxiv.org/pdf/2412.13018v2
