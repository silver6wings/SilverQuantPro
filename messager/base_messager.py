import abc


class BaseMessager:
    @abc.abstractmethod
    def send_message(self, data) -> dict:
        return {}

    @abc.abstractmethod
    def send_text(self, text: str, output: str = '', alert: bool = False) -> bool:
        return False

    @abc.abstractmethod
    def send_text_as_md(self, text: str, output: str = '', alert: bool = False) -> bool:
        return False

    @abc.abstractmethod
    def send_markdown(self, title: str, text: str, output: str = '', alert: bool = False) -> bool:
        return False
