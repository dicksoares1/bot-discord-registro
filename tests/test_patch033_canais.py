"""PATCH 033 — testes consolidando ordens administrativas e alertas de saída."""
import ast
import pathlib
import re
import unittest

BASE = pathlib.Path(__file__).resolve().parents[1]


def interpretar_exclusao():
    tree = ast.parse((BASE / "vdr442_ia_canais.py").read_text(encoding="utf-8"))
    nodes = [
        n for n in tree.body
        if (isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "EXCLUIR_AQUI_442"
                    for t in n.targets))
        or (isinstance(n, ast.FunctionDef)
            and n.name == "identificar_exclusao_atual_442")
    ]
    env = {"re": re}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "canais", "exec"), env)
    return env["identificar_exclusao_atual_442"]


class Patch033Tests(unittest.TestCase):
    def test_sintaxe_dos_modulos_existentes(self):
        for path in (
            "bot.py", "vdr442_assistente.py", "vdr442_ia_canais.py",
            "vdr442_ia_admin.py", "vdr442_ia_identidades.py",
            "vdr442_ia_contexto.py", "vdr442_ia_cerebro.py",
        ):
            compile((BASE / path).read_text(encoding="utf-8"), path, "exec")

    def test_frase_exata_do_print_ativa_ordem(self):
        identificar = interpretar_exclusao()
        for frase in (
            "exclui essa sala", "exclui esta sala",
            "excluir este canal", "apaga esse canal",
            "deleta essa sala", "remove a sala", "exclui essa sala aqui",
        ):
            with self.subTest(frase=frase):
                self.assertTrue(identificar(frase))
        for frase in (
            "como exclui essa sala?", "eu te dou a permissao",
            "explica como apagar canal", "não exclui essa sala",
            "exclui sala do membro 820", "exclui a gerencia",
        ):
            with self.subTest(frase=frase):
                self.assertFalse(identificar(frase))

    def test_so_proprietario_executa_exclusao(self):
        code = (BASE / "vdr442_ia_canais.py").read_text(encoding="utf-8")
        admin = (BASE / "vdr442_ia_admin.py").read_text(encoding="utf-8")
        self.assertIn("if not eh_proprietario_442(mensagem.author.id):", code)
        self.assertIn("not eh_proprietario_442(interaction.user.id)", code)
        self.assertIn("interaction.user.id != self.owner_id", code)
        self.assertIn("identificar_exclusao_atual_442(pergunta)", admin)
        self.assertIn("solicitar_exclusao_atual_442(mensagem, bot, pool)", admin)
        self.assertIn("await _registrar_admin_442(", code)
        self.assertIn("await canal.delete(", code)
        self.assertNotIn("eval(", code)
        self.assertNotIn("exec(", code)

    def test_alerta_gerencia_e_persistencia(self):
        code = (BASE / "vdr442_ia_canais.py").read_text(encoding="utf-8")
        assistant = (BASE / "vdr442_assistente.py").read_text(encoding="utf-8")
        self.assertIn("CANAL_GERENCIA_442 = 1237393478414241854", code)
        self.assertIn("on_member_remove", code)
        self.assertIn('custom_id="vdr033:del"', code)
        self.assertIn('custom_id="vdr033:keep"', code)
        self.assertIn("timeout=None", code)
        self.assertIn("bot.add_view(view, message_id=int(row", code)
        self.assertIn("registrar_evento_saida_442(bot, pool, guild_id)", assistant)
        self.assertIn("restaurar_saidas_pendentes_442(bot, pool, guild_id)", assistant)
        self.assertIn("guild.get_member(self.user_id) is not None", code)

    def test_nao_duplicar_ou_apagar_auto(self):
        code = (BASE / "vdr442_ia_canais.py").read_text(encoding="utf-8")
        self.assertIn('if estado == "pendente":', code)
        self.assertIn("return  # Evento repetido", code)
        self.assertIn('estado = "mantida"', code)
        self.assertIn('estado = "excluida"', code)
        self.assertIn("estado='pendente'", code)
        self.assertIn("await canal.delete(", code)
        # Na função de notificação não há exclusão de canal.
        part = code.split("async def avisar_saida_membro_442(")[1].split(
            "async def restaurar_saidas_pendentes_442(")[0]
        self.assertNotIn(".delete(", part)


if __name__ == "__main__":
    unittest.main()
