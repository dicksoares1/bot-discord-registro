"""PATCH 028 — teste estático do módulo administrativo, sem conexão Discord."""
import ast
import pathlib
import re
import unittest

BASE = pathlib.Path(__file__).resolve().parents[1]


class Patch028Tests(unittest.TestCase):
    def test_sintaxe(self):
        for nome in ("bot.py", "vdr442_assistente.py", "vdr442_ia_admin.py"):
            compile((BASE / nome).read_text(encoding="utf-8"), nome, "exec")

    def test_ordens_e_controle_de_id(self):
        caminho = BASE / "vdr442_ia_admin.py"
        tree = ast.parse(caminho.read_text(encoding="utf-8"))
        constantes = {"PROPRIETARIO_442_ID", "EXPULSAR_442", "EXPULSAR_CURTO_442",
                     "APAGAR_SALA_442", "ALVO_MENCAO_442", "ALVO_ID_442",
                     "ALVO_PASSAPORTE_442", "ALVO_APOS_EXPULSAR_442"}
        funcs = {"eh_proprietario_442", "identificar_ordem_442"}
        nodes = []
        for item in tree.body:
            if isinstance(item, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id in constantes for t in item.targets
            ):
                nodes.append(item)
            elif isinstance(item, ast.FunctionDef) and item.name in funcs:
                nodes.append(item)
        ctx = {"re": re}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(caminho), "exec"), ctx)
        self.assertTrue(ctx["eh_proprietario_442"](467673818375389194))
        self.assertFalse(ctx["eh_proprietario_442"](467673818375389195))
        self.assertEqual(
            ctx["identificar_ordem_442"](
                "expulsa o membro 820 e exclui a sala de meta dele"
            ),
            ("expulsar_e_sala", ("passaporte", "820"))
        )
        self.assertEqual(
            ctx["identificar_ordem_442"](
                "expulsa o membro <@467673818375389195> e exclui a sala de meta"
            ),
            ("expulsar_e_sala", ("discord", "467673818375389195"))
        )
        self.assertIsNone(ctx["identificar_ordem_442"](
            "como expulsar um membro do servidor?"
        ))
        self.assertIsNone(ctx["identificar_ordem_442"](
            "me explica as regras de venda"
        ))

    def test_acesso_membro_nao_autoriza_admin(self):
        text = (BASE / "vdr442_ia_admin.py").read_text(encoding="utf-8")
        self.assertIn("if not eh_proprietario_442(mensagem.author.id):", text)
        self.assertIn("interaction.user.id != self.owner_id", text)
        self.assertIn("await _registrar_admin_442(", text)
        self.assertNotIn("os.system(", text)
        self.assertNotIn("eval(", text)


if __name__ == "__main__":
    unittest.main()
