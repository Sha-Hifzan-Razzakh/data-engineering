"""The answer engine (SPEC section 7): prompts, citation validation, figure checks, traces.

Public entry points (what ASSIST-06's workflow calls)::

    from de_assist.answer import AnswerEngine, condense, prompts, build_trace

    engine = AnswerEngine(llm)                        # implements types.Answerer
    answer, gen = await engine.answer_with_trace(question, evidence, history=turns, as_of=t)
    c = await condense(llm, turns, message)           # c.question: the standalone question
    p = prompts.build_plan_prompt(question, queries, recipes, now=now)   # plan.v1
    steps, problems = prompts.parse_plan(raw_reply)
    trace = build_trace(question=..., evidence=..., generation=gen, answer=answer, ...)
"""

from de_assist.answer import prompts
from de_assist.answer.conversation import Condensed, condense, conversation_block
from de_assist.answer.engine import AnswerEngine, AnswerTrace
from de_assist.answer.figures import check_figures, extract_figures
from de_assist.answer.trace import build_trace

__all__ = [
    "AnswerEngine",
    "AnswerTrace",
    "Condensed",
    "build_trace",
    "check_figures",
    "condense",
    "conversation_block",
    "extract_figures",
    "prompts",
]
