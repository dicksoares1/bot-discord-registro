"""PATCH 045 — testes da resenha contextual do Vida Rasa 442."""
import ast
import pathlib
import unittest

import discord
from vdr442_ia_resenha import resposta_resenha_442
from vdr442_ia_resenha_mencao import (
    interpretar_resenha_035, interpretar_resenha_contextual_045,
    texto_resenha_contextual_045,
)

ROOT = pathlib.Path(__file__).resolve().parents[1]


class TestPatch045(unittest.TestCase):
    def test_sintaxe(self):
        for path in ("vdr442_assistente.py", "vdr442_ia_resenha_mencao.py",
                     "vdr442_ia_dialogo.py", "vdr442_ia_resenha.py"):
            ast.parse((ROOT / path).read_text(encoding="utf8"))

    def test_manda_o_membro_se_ferrar_por_mencao(self):
        ordem = interpretar_resenha_contextual_045(
            "MANDA O <@123456789012345678> SE FERRAR!"
        )
        self.assertEqual(ordem, ("<@123456789012345678>", "se_ferrar", True, ""))

    def test_manda_por_apelido_sem_ping_inesperado(self):
        ordem = interpretar_resenha_contextual_045(
            "manda o Dreck se ferrar"
        )
        self.assertEqual(ordem, ("Dreck", "se_ferrar", False, ""))

    def test_bronca_ao_leon_tematica(self):
        ordem = interpretar_resenha_contextual_045(
            "por favor xingue o Leon respeitosamente sobre as questões da fac que não estão em dia"
        )
        self.assertIsNotNone(ordem)
        self.assertEqual(ordem[0], "Leon")
        self.assertEqual(ordem[1], "bronca")
        self.assertEqual(ordem[2], False)
        self.assertIn("questões da fac", ordem[3])

    def test_zoa_membro(self):
        self.assertEqual(
            interpretar_resenha_contextual_045("zoa o Dreck"),
            ("Dreck", "bronca", False, "")
        )

    def test_cobrar_meta(self):
        ordem = interpretar_resenha_contextual_045(
            "cobra o Leon sobre as metas atrasadas"
        )
        self.assertEqual(ordem, ("Leon", "bronca", False, "as metas atrasadas"))

    def test_resposta_resenha_sem_bloqueio_formal(self):
        membro = type("Membro", (), {"display_name": "Leon"})()
        for acao in ("se_ferrar", "resenha_forte", "bronca"):
            texto = texto_resenha_contextual_045(membro, acao, "as metas")
            self.assertIn("Leon", texto)
            self.assertNotIn("não posso ajudar", texto.casefold())
            self.assertNotIn("desculpa", texto.casefold())

    def test_provocacoes_diretas_do_print(self):
        for frase in (
            "filho da puta eu te criei, tem que obedecer",
            "442 vai se ferrar",
            "442 tu é um bot burro",
        ):
            with self.subTest(frase=frase):
                retorno = resposta_resenha_442(frase)
                self.assertIsNotNone(retorno)
                self.assertNotIn("desculpa", retorno.casefold())
                self.assertNotIn("não posso ajudar", retorno.casefold())

    def test_preserva_roteador_antigo(self):
        self.assertEqual(
            interpretar_resenha_035(
                "fala pro frajolaz se fuder e cuidar da vida dele, e outra marca ele."
            ), ("frajolaz", "se fuder", True)
        )

    def test_nao_dispara_em_perguntas_e_administracao(self):
        for frase in ("quem é o Leon?",
                      "expulsa o membro 820 e exclui sala",
                      "manda pro @everyone se ferrar",
                      "como mandar o Dreck se ferrar?",
                      "avisa o Dreck na sala dele que a meta atrasou"):
            self.assertIsNone(interpretar_resenha_contextual_045(frase), frase)

    def test_mencao_permissao_e_roteiro_preservados(self):
        fonte = (ROOT / "vdr442_ia_resenha_mencao.py").read_text(encoding="utf8")
        assistente = (ROOT / "vdr442_assistente.py").read_text(encoding="utf8")
        self.assertIn("resolver_identidade_442(", fonte)
        self.assertIn("users=[membro] if marcar else []", fonte)
        self.assertIn("everyone=False, roles=False", fonte)
        self.assertIn("INTERVALO_PING_035 = 45", fonte)
        self.assertLess(
            assistente.index("await executar_resenha_dirigida_035("),
            assistente.index("await investigar_cerebro_442(")
        )


if __name__ == "__main__":
    unittest.main()
