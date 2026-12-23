import asyncio
import smtplib
from email.message import EmailMessage

from twilio.rest import Client


class EmailNotifier:
    def __init__(self, enabled: bool, host: str, port: int, username: str, password: str, sender: str, recipients: list[str], use_tls: bool) -> None:
        self.enabled = enabled
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.sender = sender
        self.recipients = recipients
        self.use_tls = use_tls

    async def send(self, subject: str, body: str) -> list[tuple[str, bool, str | None]]:
        if not self.enabled or not self.recipients:
            return []

        msg = EmailMessage()
        msg["From"] = self.sender
        msg["To"] = ", ".join(self.recipients)
        msg["Subject"] = subject
        msg.set_content(body)

        def _send() -> None:
            with smtplib.SMTP(self.host, self.port, timeout=30) as server:
                if self.use_tls:
                    server.starttls()
                if self.username:
                    server.login(self.username, self.password)
                server.send_message(msg)

        try:
            await asyncio.to_thread(_send)
            return [(recipient, True, None) for recipient in self.recipients]
        except Exception as exc:
            return [(recipient, False, str(exc)) for recipient in self.recipients]


class SmsNotifier:
    def __init__(self, enabled: bool, account_sid: str, auth_token: str, from_number: str, to_numbers: list[str]) -> None:
        self.enabled = enabled
        self.from_number = from_number
        self.to_numbers = to_numbers
        self.client = Client(account_sid, auth_token) if enabled else None

    async def send(self, body: str) -> list[tuple[str, bool, str | None]]:
        if not self.enabled or not self.client or not self.to_numbers:
            return []

        def _send_single(to_number: str) -> tuple[str, bool, str | None]:
            try:
                self.client.messages.create(body=body, from_=self.from_number, to=to_number)
                return (to_number, True, None)
            except Exception as exc:
                return (to_number, False, str(exc))

        tasks = [asyncio.to_thread(_send_single, to_number) for to_number in self.to_numbers]
        return await asyncio.gather(*tasks)
