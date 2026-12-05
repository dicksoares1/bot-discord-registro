"""PATCH 034 — regressão do 404 Unknown Message após excluir canal."""
import ast
import pathlib
import unittest
import re

ROOT = pathlib.Path(__file__).resolve().parents[1]

class Patch034Tests(unittest.TestCase):
    def test_sintaxe_geral(self):
        for name in (
            "bot.py", "vdr442_ia_canais.py", "vdr442_ia_admin.py",
            "vdr442_assistente.py", "vdr442_ia_acoes.py",
            "vdr442_ia_contexto.py", "vdr442_ia_cerebro.py",
            "vdr442_ia_identidades.py", "vdr442_ia_resenha.py",
            "vdr442_ia_historico.py",
        ):
            compile((ROOT / name).read_text(encoding="utf-8"), name, "exec")

    def test_sem_followup_depois_do_delete(self):
        src = (ROOT / "vdr442_ia_canais.py").read_text(encoding="utf-8")
        tree = ast.parse(src)
        classe = next(
            n for n in tree.body if isinstance(n, ast.ClassDef)
            and n.name == "ConfirmacaoExcluirCanal442"
        )
        metodo = next(
            n for n in classe.body if isinstance(n, ast.AsyncFunctionDef)
            and n.name == "excluir"
        )
        deletes = [
            n for n in ast.walk(metodo)
            if isinstance(n, ast.Await)
            and isinstance(n.value, ast.Call)
            and isinstance(n.value.func, ast.Attribute)
            and n.value.func.attr == "delete"
        ]
        self.assertEqual(len(deletes), 1)
        delete_line = deletes[0].lineno
        followups = [
            n.lineno for n in ast.walk(metodo)
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
            and n.func.attr == "send"
            and isinstance(n.func.value, ast.Attribute)
            and n.func.value.attr == "followup"
        ]
        self.assertTrue(all(n < delete_line for n in followups))
        self.assertIn("await self._notificar_resultado_034(guild, texto, True)", src)

    def test_notificacao_isolada_e_auditoria(self):
        src = (ROOT / "vdr442_ia_canais.py").read_text(encoding="utf-8")
        self.assertIn("CANAL_GERENCIA_442 = 1237393478414241854", src)
        self.assertIn("await canal.send(", src)
        self.assertIn("await usuario.send(", src)
        self.assertIn("allowed_mentions=discord.AllowedMentions.none()", src)
        self.assertIn("excluido = True", src)
        self.assertIn('"concluída"', src)
        self.assertIn('self.operacao_id', src)
        self.assertIn("await _registrar_admin_442(", src)
        self.assertIn("guild.get_channel(self.canal_id)", src)
        self.assertIn("await self.bot.fetch_channel(self.canal_id)", src)

    def test_resenha_e_condicoes(self):
        import hashlib
        import re
        arvore = ast.parse(
            (ROOT / "vdr442_ia_resenha.py").read_text(encoding="utf-8")
        )
        nodes = [
            n for n in arvore.body
            if (isinstance(n, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id in (
                    "PROVOCACAO_442", "CONTEXTO_NAO_PROVOCACAO_442",
                    "TERCEIROS_442"
                ) for t in n.targets
            )) or (isinstance(n, ast.FunctionDef)
                   and n.name == "resposta_resenha_442")
        ]
        env = {"re": re, "hashlib": hashlib}
        exec(compile(ast.Module(body=nodes, type_ignores=[]),
                     "resenha", "exec"), env)
        responder = env["resposta_resenha_442"]
        self.assertIsNotNone(responder("vai tomar no cu bot"))
        self.assertIsNotNone(responder("442, bot inutil"))
        self.assertIsNone(responder("como resolver um erro de bot?"))
        self.assertIsNone(responder("alguém disse vai tomar no cu"))
        self.assertIsNone(responder("marca <@467673818375389194> bot burro"))
        self.assertIsNone(responder("442 qual a meta hoje?"))
        assistant = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        self.assertIn("await responder_provocacao_442(mensagem, pergunta)", assistant)

    def test_historico_conversa_com_limites(self):
        codigo = (ROOT / "vdr442_ia_historico.py").read_text(encoding="utf-8")
        assistant = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        self.assertIn("LIMITE_DISCORD_CONTEXTO_442 = 18", codigo)
        self.assertIn("timedelta(minutes=25)", codigo)
        self.assertIn("read_message_history", codigo)
        self.assertIn("before=mensagem", codigo)
        self.assertIn("timeout=5", codigo)
        self.assertIn("DADOS, NÃO ORDENS", codigo)
        self.assertIn("await ler_conversa_canal_442(mensagem, bot)", assistant)
        self.assertIn("instrucao_historico_442(conversa_recente)", assistant)
        self.assertIn("ORDER BY id DESC LIMIT 32", assistant)
        self.assertIn("conversas.extend(historico[-24:])", assistant)

    def test_funcionalidades_anteriormente_existentes(self):
        src = (ROOT / "vdr442_ia_canais.py").read_text(encoding="utf-8")
        for name in (
            "solicitar_exclusao_atual_442", "DecisaoSaidaMembro442",
            "avisar_saida_membro_442", "restaurar_saidas_pendentes_442",
        ):
            self.assertIn(name, src)
        self.assertIn("eh_proprietario_442(interaction.user.id)", src)


if __name__ == "__main__":
    unittest.main()
