import ast
import pathlib
import re
import types
import unittest

ROOT=pathlib.Path(__file__).resolve().parents[1]
ACOES=(ROOT/"vdr442_ia_acoes.py").read_text(encoding="utf-8")
ASSISTENTE=(ROOT/"vdr442_assistente.py").read_text(encoding="utf-8")
BOT=(ROOT/"bot.py").read_text(encoding="utf-8")
TREE=ast.parse(ACOES)
NAMES={"intencao_limpeza_442","classificar_preferencia_442",
       "_permitido_limpar_442","_deve_preservar_442","resumo_preferencia_442"}
NODES=[n for n in TREE.body if isinstance(n,ast.FunctionDef) and n.name in NAMES]
S={"re":re,"PADROES_LIMPEZA_442":(
    re.compile(r"\b(?:limp(?:a|ar|e)|apag(?:a|ar|ue)|exclu(?:i|ir)|delet(?:a|ar))\b.{0,65}\b(?:mensage(?:m|ns)|conversa|chat|hist[oó]rico)\b",re.I),
    re.compile(r"\b(?:deixa|deixar|mantenha|manter)\b.{0,65}\b(?:s[oó]|apenas|somente)\b.{0,45}\bpainel\b",re.I),
    re.compile(r"\b(?:limp(?:a|ar|e)|apag(?:a|ar|ue))\b.{0,50}\b(?:sala|canal)\b",re.I)
)}
S["discord"]=types.SimpleNamespace(MessageType=types.SimpleNamespace(default=0))
exec(compile(ast.Module(body=NODES,type_ignores=[]),"<IA-testes>", "exec"),S)

class TestAcoes442(unittest.TestCase):
    def test_sintaxe_de_tudo(self):
        for nome,conteudo in (("bot.py",BOT),("vdr442_ia_acoes.py",ACOES),
                               ("vdr442_assistente.py",ASSISTENTE)):
            compile(conteudo,nome,"exec")

    def test_comandos_limpeza(self):
        for phrase in ("limpa o chat", "apaga as mensagens da sala",
                       "limpar o histórico", "deixa somente o painel",
                       "apague a conversa", "limpa a sala"):
            self.assertTrue(S["intencao_limpeza_442"](phrase),phrase)

    def test_perguntas_nao_apagam(self):
        for phrase in ("como limpar o chat", "onde fica o painel",
                       "porque a sala está vazia", "quero ver minha meta"):
            self.assertFalse(S["intencao_limpeza_442"](phrase),phrase)

    def test_preferencias_progressivas(self):
        for phrase,valor in (
            ("prefiro respostas curtas","curto"),
            ("responde mais detalhado","detalhado"),
            ("fale comigo formal","formal"),
            ("fala de forma descontraída","descontraido"),
            ("esqueça minhas preferências","esquecer")
        ):
            self.assertEqual(S["classificar_preferencia_442"](phrase),valor,phrase)

    def test_sem_inferencia_de_perfil_sensivel(self):
        self.assertIsNone(S["classificar_preferencia_442"]("falar sobre metas"))

    def test_membro_sem_cargo_nao_limpa_canal(self):
        usuario=types.SimpleNamespace(roles=[],id=42)
        channel=types.SimpleNamespace(
            guild=object(),permissions_for=lambda usuario:
            types.SimpleNamespace(administrator=False,manage_messages=False))
        self.assertFalse(S["_permitido_limpar_442"](usuario,channel,42,99))

    def test_cargo_01_pode_limpar(self):
        usuario=types.SimpleNamespace(roles=[types.SimpleNamespace(id=99)])
        channel=types.SimpleNamespace(
            guild=object(),permissions_for=lambda usuario:
            types.SimpleNamespace(administrator=False,manage_messages=False))
        self.assertTrue(S["_permitido_limpar_442"](usuario,channel,42,99))

    def test_preservar_painel_anexo_embed_botao_fixada(self):
        def msg(**updates):
            fields=dict(id=500,pinned=False,attachments=[],embeds=[],components=[],type=0)
            fields.update(updates)
            return types.SimpleNamespace(**fields)
        fn=S["_deve_preservar_442"]
        self.assertTrue(fn(msg(),{500}))
        self.assertTrue(fn(msg(pinned=True),set()))
        self.assertTrue(fn(msg(attachments=[object()]),set()))
        self.assertTrue(fn(msg(embeds=[object()]),set()))
        self.assertTrue(fn(msg(components=[object()]),set()))
        self.assertFalse(fn(msg(),set()))

    def test_confirmacao_e_auditoria(self):
        self.assertIn("class ConfirmarLimpeza442(discord.ui.View):",ACOES)
        self.assertIn("if interaction.user.id != self.autor_id",ACOES)
        self.assertIn("await _ids_paineis_442(pool, canal.id, dono_id)",ACOES)
        self.assertIn("LIMITE_LIMPEZA_442 = 250",ACOES)
        self.assertIn("logger.warning",ACOES)

    def test_integracao_e_memoria_sem_vazar_canal(self):
        self.assertIn("CARGO_01_ID",BOT)
        self.assertIn("GROQ_API_KEY, CARGO_01_ID",BOT)
        self.assertIn("consultar_preferencia_442",ASSISTENTE)
        self.assertIn("salvar_preferencia_442",ASSISTENTE)
        self.assertIn("WHERE guild_id=$1 AND user_id=$2 AND channel_id=$3",ASSISTENTE)

    def test_preservar_outros_sistemas(self):
        for line in ("await on_message_lavagem(message)",
                     "await on_message_bau_ocr(message)",
                     "await bot.process_commands(message)",
                     "await responder_assistente_442("):
            self.assertIn(line,BOT)

if __name__=="__main__":
    unittest.main()
