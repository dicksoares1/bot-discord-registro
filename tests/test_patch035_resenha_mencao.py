"""PATCH 035 — linguagem de resenha com menção real de membro."""
import ast
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def carregar_interpretador():
    src = (ROOT / "vdr442_ia_resenha_mencao.py").read_text(encoding="utf8")
    tree = ast.parse(src)
    nomes = {"ORDEM_RESENHA_035", "ORDEM_MENCIONAR_035", "BLOQUEIO_ALVO_035"}
    elementos = [
        node for node in tree.body
        if (isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id in nomes
            for target in node.targets
        )) or (isinstance(node, ast.FunctionDef)
               and node.name == "interpretar_resenha_035")
    ]
    ctx = {"re": re}
    exec(compile(ast.Module(body=elementos, type_ignores=[]), "resenha035", "exec"), ctx)
    return ctx["interpretar_resenha_035"]


class TestPatch035(unittest.TestCase):
    def test_sintaxe(self):
        for path in ("vdr442_assistente.py", "vdr442_ia_resenha_mencao.py",
                     "vdr442_ia_identidades.py", "vdr442_ia_admin.py",
                     "vdr442_ia_resenha.py", "bot.py"):
            compile((ROOT / path).read_text(encoding="utf8"), path, "exec")

    def test_frase_exata_do_print(self):
        parse = carregar_interpretador()
        self.assertEqual(
            parse("fala pro frajolaz se fuder e cuidar da vida dele, e outra marca ele."),
            ("frajolaz", "se fuder", True)
        )

    def test_pedido_explicito_sem_mencao(self):
        parse = carregar_interpretador()
        self.assertEqual(parse("manda pro frajolaz tomar no cu"),
                         ("frajolaz", "tomar no cu", False))
        self.assertEqual(parse("fala para o Leon cuidar da vida dele"),
                         ("Leon", "cuidar da vida dele", False))

    def test_nao_sequestra_conversa(self):
        parse = carregar_interpretador()
        self.assertIsNone(parse("quem é o frajolaz?"))
        self.assertIsNone(parse("já falei pro frajolaz se fuder"))
        self.assertIsNone(parse("manda pro @everyone se fuder"))
        self.assertIsNone(parse("expulsa membro 820 e apaga sala"))

    def test_mencao_autorizada_somente_ao_alvo(self):
        src = (ROOT / "vdr442_ia_resenha_mencao.py").read_text(encoding="utf8")
        assistant = (ROOT / "vdr442_assistente.py").read_text(encoding="utf8")
        self.assertIn("users=[membro] if marcar else []", src)
        self.assertIn("everyone=False, roles=False", src)
        self.assertIn("mention_author=False", src)
        self.assertIn("INTERVALO_PING_035 = 45", src)
        self.assertIn("resolver_identidade_442(", src)
        self.assertIn("vai tomar no cu e cuidar da tua vida", src)
        self.assertIn("await executar_resenha_dirigida_035(mensagem, pool, pergunta)", assistant)
        self.assertLess(assistant.index("await executar_resenha_dirigida_035("),
                        assistant.index("await investigar_cerebro_442("))


if __name__ == "__main__":
    unittest.main()
