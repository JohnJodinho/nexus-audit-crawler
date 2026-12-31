"""Tests for the reason code vocabulary and its mappings."""

from app import reason_codes


def test_reason_dict_has_code_and_optional_detail():
    assert reason_codes.reason("not_covered") == {"code": "not_covered"}
    assert reason_codes.reason("not_covered", "No chunk covered.") == {
        "code": "not_covered",
        "detail": "No chunk covered.",
    }


def test_is_leg_failure():
    assert reason_codes.is_leg_failure({"code": "embedding_error"}) is True
    assert (
        reason_codes.is_leg_failure({"code": "reranker_too_many_tokens"})
        is True
    )
    assert (
        reason_codes.is_leg_failure({"code": "embedding_unconfigured"})
        is False
    )
    assert reason_codes.is_leg_failure({"code": "not_covered"}) is False
    assert reason_codes.is_leg_failure(None) is False
    assert reason_codes.is_leg_failure("embedding_error") is False


def test_for_embedding_error():
    assert (
        reason_codes.for_embedding_error(
            RuntimeError("Embedding service returned 400: too_many_tokens")
        )
        == "reranker_too_many_tokens"
    )
    assert (
        reason_codes.for_embedding_error(RuntimeError("service down"))
        == "embedding_error"
    )


def test_for_llm_status_rate_limited():
    assert reason_codes.for_llm_status(
        {"status": "rate_limited", "retry_after": 5}
    ) == {
        "code": "rate_limited",
        "detail": "Both models rate limited, retry after 5s.",
    }
    assert reason_codes.for_llm_status({"status": "rate_limited"}) == {
        "code": "rate_limited"
    }


def test_for_llm_status_unconfigured_and_error():
    assert (
        reason_codes.for_llm_status({"status": "unconfigured"})["code"]
        == "llm_unconfigured"
    )
    assert reason_codes.for_llm_status(
        {"status": "error", "reason": "LLM returned no choices."}
    ) == {"code": "llm_error", "detail": "LLM returned no choices."}
    assert reason_codes.for_llm_status({"status": "error"}) == {
        "code": "llm_error"
    }


def test_for_llm_status_ok_or_unknown_is_none():
    assert reason_codes.for_llm_status({"status": "ok"}) is None
    assert reason_codes.for_llm_status(None) is None
    assert reason_codes.for_llm_status({"status": "weird"}) is None
