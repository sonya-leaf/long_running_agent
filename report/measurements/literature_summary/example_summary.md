# How Researchers Evaluate Retrieval-Augmented Generation: Evidence from Three Papers

## Scope and Search Limitations

This summary draws on three supplied papers only. The search budget was not exhausted, and the evidence base is not exhaustive. Two of the three papers are available as truncated full texts; the third is available through an abstract and a truncated excerpt. These distinctions are noted throughout.

## Relevant Papers

**Ragas: Automated Evaluation of RAG [2309.15217v2].** This paper introduces a reference-free, automated evaluation framework that separates RAG quality into three dimensions: Faithfulness (whether generated claims are supported by retrieved context), Answer Relevance (whether the answer addresses the original question), and Context Relevance (whether retrieved context is focused) [2309.15217v2]. Faithfulness is computed by prompting an LLM to decompose the answer into statements and verify each against the context; Answer Relevance compares the original question with LLM-generated questions derived from the answer using embedding similarity; Context Relevance estimates the proportion of context sentences extracted as crucial [2309.15217v2]. The authors constructed a 50-page WikiEval dataset with human annotations and reported pairwise agreement with human annotators, comparing their metrics against GPT-score and GPT-ranking baselines [2309.15217v2]. Reported agreement was 0.95 for Faithfulness, 0.78 for Answer Relevance, and 0.70 for Context Relevance, versus 0.72/0.52/0.63 for GPT Score and 0.54/0.40/0.52 for GPT Ranking [2309.15217v2]. The supplied text is truncated in the experiments and lacks the full limitations discussion [2309.15217v2].

**Automated Literature Review Using NLP and RAG [2411.18583v1].** This paper evaluates a RAG-based literature-review generation system (GPT-3.5-turbo) against spaCy and Simple T5 baselines on the SciTLDR dataset using ROUGE metrics (ROUGE-N, ROUGE-L, ROUGE-Lsum) [2411.18583v1]. The RAG/LLM system achieved the highest ROUGE-1 score (0.364), with T5 second (0.268) and spaCy last (0.257); the LLM also led on ROUGE-2, while T5 led on ROUGE-L and ROUGE-Lsum [2411.18583v1]. This evaluation is summary-overlap based rather than an assessment of retrieval faithfulness or context relevance [2411.18583v1]. The supplied text is truncated in the user-evaluation section [2411.18583v1].

**Engineering the RAG Stack [2601.05264v1].** This systematic literature review presents RAG architecture and trust frameworks and explicitly discusses evaluation inconsistency, stating that standardized benchmarks are underutilized and custom evaluation criteria predominate, limiting cross-study comparability [2601.05264v1]. It lists citation, abstention, and source filtering/scoring as trust-layer evaluation mechanisms, citing systems such as WebGPT, ALCE, and RAGAS [2601.05264v1]. The excerpt is truncated before detailed evaluation-framework sections, so those specifics are unavailable [2601.05264v1].

## Shared Findings and Differences

Across the papers, evaluation approaches diverge along a spectrum from reference-based overlap metrics to reference-free, multi-dimensional assessment. The Ragas work judges quality against human annotations without requiring reference answers, and finds its statement-verification and question-reconstruction metrics align more closely with human judgments than direct LLM scoring or ranking [2309.15217v2]. The literature-review paper instead uses ROUGE overlap against reference summaries on SciTLDR, a reference-based approach that captures surface similarity but does not assess grounding in retrieved context [2411.18583v1]. The survey frames this divergence as a field-level problem: evaluation criteria are largely custom and standardized benchmarks are underused, which the authors argue limits comparability across studies [2601.05264v1].

## Evidence Limitations

- Ragas evidence comes from a truncated full text; the reported agreement figures are drawn from the supplied excerpt [2309.15217v2].
- The literature-review paper is a single-task, single-benchmark study using ROUGE; ROUGE measures overlap with references, not faithfulness to retrieved sources or relevance of retrieved context [2411.18583v1].
- The survey claims about evaluation inconsistency are supported by its stated analysis, but the detailed quantitative assessment frameworks are not available in the truncated excerpt [2601.05264v1].
- No single paper in this set provides a unified, standard evaluation protocol covering both retrieval and generation quality across tasks [2309.15217v2][2411.18583v1][2601.05264v1].

## References

- [2309.15217v2] Ragas: Automated Evaluation of Retrieval Augmented Generation — Shahul Es, Jithin James, Luis Espinosa-Anke, Steven Schockaert: https://arxiv.org/pdf/2309.15217v2
- [2411.18583v1] Automated Literature Review Using NLP Techniques and LLM-Based Retrieval-Augmented Generation — Nurshat Fateh Ali, Md. Mahdi Mohtasim, Shakil Mosharrof, T. Gopi Krishna: https://arxiv.org/pdf/2411.18583v1
- [2601.05264v1] Engineering the RAG Stack: A Comprehensive Review of the Architecture and Trust Frameworks for Retrieval-Augmented Generation Systems — Dean Wampler, Dave Nielson, Alireza Seddighi: https://arxiv.org/pdf/2601.05264v1
