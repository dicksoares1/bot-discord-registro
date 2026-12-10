# PATCH 042 — testes simulados sem rede, Discord real ou banco.
import unittest
from types import SimpleNamespace

from vdr442_ia_conhecimento import (
    consultar_canal_442, contexto_canais_visiveis_442,
    normalizar_conhecimento_442, _intencao_canal_442,
)


class CanalFalso:
    def __init__(self, nome, cid, liberado=True):
        self.name, self.id = nome, cid
        self.category = SimpleNamespace(name="VIDA RASA")
        self.liberado = liberado
        self.mention = f"<#{cid}>"

    def permissions_for(self, membro):
        permitido = self.liberado and getattr(membro, "autorizado", True)
        return SimpleNamespace(view_channel=permitido, read_message_history=permitido)


class TestConhecimento442(unittest.TestCase):
    def setUp(self):
        membro = SimpleNamespace(autorizado=True)
        bot = SimpleNamespace(autorizado=True)
        canais = [
            CanalFalso("solicitar-ausencia", 111111111111111111),
            CanalFalso("ausencias-registradas", 222222222222222222),
            CanalFalso("regras-cpx", 333333333333333333),
            CanalFalso("gerencia-secreta", 444444444444444444, False),
        ]
        self.mensagem = SimpleNamespace(
            guild=SimpleNamespace(text_channels=canais, me=bot), author=membro
        )

    def test_ausencia_solicitacao(self):
        tratado, resposta = consultar_canal_442(
            self.mensagem, "onde fica ausencia"
        )
        self.assertTrue(tratado)
        self.assertIn("<#111111111111111111>", resposta)
        self.assertNotIn("<#222222222222222222>", resposta)

    def test_ausencias_registradas(self):
        tratado, resposta = consultar_canal_442(
            self.mensagem, "onde vejo ausencias registradas?"
        )
        self.assertTrue(tratado)
        self.assertIn("<#222222222222222222>", resposta)

    def test_regras(self):
        tratado, resposta = consultar_canal_442(
            self.mensagem, "qual canal tem as regras?"
        )
        self.assertTrue(tratado)
        self.assertIn("<#333333333333333333>", resposta)

    def test_sem_expor_privados(self):
        mapa = contexto_canais_visiveis_442(self.mensagem)
        self.assertNotIn("gerencia-secreta", mapa)
        tratado, resposta = consultar_canal_442(
            self.mensagem, "onde fica gerencia secreta?"
        )
        self.assertTrue(tratado)
        self.assertNotIn("<#444444444444444444>", resposta)

    def test_nao_sequestrar_envio(self):
        self.assertIsNone(_intencao_canal_442(
            "avisa o Dreck na sala dele que a meta atrasou"
        ))

    def test_normalizacao(self):
        self.assertEqual(
            normalizar_conhecimento_442("SOLICITAR-AUSÊNCIA"),
            "solicitar ausencia",
        )


if __name__ == "__main__":
    unittest.main()
