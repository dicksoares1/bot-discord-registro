"""PATCH 039 — voz original de RP, ordens sociais e quantidades corretas."""
import ast
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def carregar(nome, funcs, values, env):
    tree = ast.parse((ROOT / nome).read_text(encoding="utf-8"))
    selecionados = [
        node for node in tree.body
        if (isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name in funcs)
        or (isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id in values
            for t in node.targets
        ))
    ]
    exec(compile(ast.Module(body=selecionados, type_ignores=[]), nome, "exec"), env)
    return env


class TestPatch039(unittest.TestCase):
    def test_sintaxe_dos_sistemas(self):
        for nome in (
            "bot.py", "vdr442_assistente.py", "vdr442_ia_contexto.py",
            "vdr442_ia_cerebro.py", "vdr442_ia_dialogo.py",
            "vdr442_ia_resenha.py", "vdr442_ia_identidades.py",
            "vdr442_ia_dedupe.py", "vdr442_ia_admin.py"
        ):
            compile((ROOT / nome).read_text(encoding="utf-8"), nome, "exec")

    def test_ordens_de_resenha_reais(self):
        env = carregar(
            "vdr442_ia_dialogo.py", {"interpretar_resenha_social_039"},
            {"ORDEM_SOCIAL_039", "OLHAR_MEMBRO_039", "OUTROS_COMANDOS_039"},
            {"re": re}
        )
        interpretar = env["interpretar_resenha_social_039"]
        self.assertEqual(
            interpretar("manda a vivi ir trabalhar"),
            ("mandar", "vivi", "ir trabalhar")
        )
        self.assertEqual(
            interpretar("manda o frajola procurar ajuda"),
            ("mandar", "frajola", "procurar ajuda")
        )
        self.assertEqual(
            interpretar("olha a violet ai"),
            ("olhar", "violet", "")
        )
        self.assertIsNone(interpretar("exclui essa sala"))
        self.assertIsNone(interpretar("quem é a Violet?"))

    def test_ativacao_quando_442_e_chamado_no_final(self):
        import types
        env = carregar(
            "vdr442_assistente.py", {"_ativacao_442", "_pergunta_442"},
            set(), {"re": re}
        )
        bot = types.SimpleNamespace(
            id=777777777777777777,
            mentioned_in=lambda mensagem: False
        )
        mensagem = types.SimpleNamespace(
            guild=types.SimpleNamespace(id=50),
            content="só 18 cápsulas tá doida 442?"
        )
        self.assertTrue(env["_ativacao_442"](mensagem, bot))
        self.assertEqual(
            env["_pergunta_442"](mensagem, bot),
            "só 18 cápsulas tá doida"
        )
        mensagem.content = "442 quem é a Violet?"
        self.assertEqual(env["_pergunta_442"](mensagem, bot), "quem é a Violet")
        mensagem.content = "registro 1442020202"
        self.assertFalse(env["_ativacao_442"](mensagem, bot))

    def test_producao_e_insumos_somados_em_unidades(self):
        conteudo = (ROOT / "vdr442_ia_contexto.py").read_text(encoding="utf-8")
        self.assertIn("SUM(capsulas)", conteudo)
        self.assertIn("SUM(municoes)", conteudo)
        self.assertIn("SUM(quantidade)", conteudo)
        self.assertIn("GROUP BY tipo", conteudo)
        self.assertIn("COUNT(*), COALESCE(SUM(capsulas),0)", conteudo)
        self.assertIn("quantidade de registros NÃO é quantidade de itens", conteudo)

    def test_followup_de_quantidade_reusa_membro(self):
        env = carregar(
            "vdr442_ia_cerebro.py", set(),
            {"PADRAO_CONFERIR_QUANTIDADE_039"}, {"re": re}
        )
        rx = env["PADRAO_CONFERIR_QUANTIDADE_039"]
        self.assertIsNotNone(rx.search("só 18 cápsulas tá doida"))
        self.assertIsNotNone(rx.search("apenas 20 munições?"))
        self.assertIsNone(rx.search("tá de férias?"))

    def test_rota_seguranca_preservada(self):
        texto = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        self.assertIn("await reivindicar_mensagem_442(mensagem, pool)", texto)
        self.assertIn("await receber_ordem_proprietario_442(", texto)
        self.assertIn("await responder_resenha_social_039(mensagem, pool, pergunta)", texto)
        self.assertLess(
            texto.index("await receber_ordem_proprietario_442("),
            texto.index("await responder_resenha_social_039(")
        )
        self.assertLess(
            texto.index("await responder_resenha_social_039("),
            texto.index("await investigar_cerebro_442(")
        )


if __name__ == "__main__":
    unittest.main()
