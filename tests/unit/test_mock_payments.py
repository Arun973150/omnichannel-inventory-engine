from pathlib import Path

from httpx import ASGITransport, AsyncClient

from harness.mock_payment.app import MockConfig, create_mock_app


def client_for(state: Path) -> AsyncClient:
    app = create_mock_app(MockConfig(state_path=str(state)))
    return AsyncClient(transport=ASGITransport(app), base_url="http://mock")


async def test_a_restarted_provider_remembers_charges_and_voids(tmp_path: Path) -> None:
    state = tmp_path / "payments.db"
    async with client_for(state) as before:
        await before.post("/charges", json={"key": "o-1", "amount_minor": 500, "token": "tok_ok"})
        await before.post("/charges/o-2/void")

    async with client_for(state) as after:  # a new process on the same volume
        charged = await after.get("/charges/o-1")
        voided = await after.get("/charges/o-2")
        replay = await after.post(
            "/charges", json={"key": "o-1", "amount_minor": 500, "token": "tok_decline"}
        )

    assert charged.json()["status"] == "succeeded"
    assert voided.json()["status"] == "voided"
    assert replay.status_code == 200  # still the original outcome, not a new charge
