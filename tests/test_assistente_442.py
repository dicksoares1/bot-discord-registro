import ast
import pathlib
import re
import types
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
ASSISTENTE = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
BOT = (ROOT / "bot.py").read_text(encoding="utf-8")
TREE = ast.parse(ASSISTENTE)
FUNCOES = {"_ativacao_442", "_pergunta_442", "_contexto_meta_442"}
NODES = [x for x in TREE.body if isinstance(x, ast.FunctionDef) and x.name in FUNCOES]
GLOBAL = {"re": re, "json": __import__("json")}
exec(compile(ast.Module(body=NODES, type_ignores=[]), "<teste-de-funcoes>", "exec"), GLOBAL)

class MockBot:
    id = 9001
    def mentioned_in(self, msg):
        return self.id in msg.mentions

class MockChannel:
    id = 100
    def permissions_for(self, member):
        return types.SimpleNamespace(view_channel=True)

class TestIA442(unittest.TestCase):
    def test_compilacao_ambos_arquivos(self):
        compile(BOT,"bot.py","exec")
        compile(ASSISTENTE,"vdr442_assistente.py","exec")

    def test_ativacao_por_nome(self):
        for phrase in ("442, bom dia", "oi 442, tudo bem?", "fala 442 me ajuda",
                       "OPA 442!", "442"):
            msg = types.SimpleNamespace(guild=object(), content=phrase, mentions=[])
            self.assertTrue(GLOBAL["_ativacao_442"](msg, MockBot()), phrase)

    def test_mensagem_com_numero_nao_ativa(self):
        for phrase in ("minha venda foi 442 reais", "a meta foi 1442", "4421 unidades"):
            msg = types.SimpleNamespace(guild=object(), content=phrase, mentions=[])
            self.assertFalse(GLOBAL["_ativacao_442"](msg, MockBot()), phrase)

    def test_mencao_ativa(self):
        msg = types.SimpleNamespace(guild=object(), content="<@9001> ajuda", mentions=[9001])
        self.assertTrue(GLOBAL["_ativacao_442"](msg, MockBot()))
        self.assertEqual(GLOBAL["_pergunta_442"](msg, MockBot()), "ajuda")

    def test_meta_somente_na_sala_do_proprio_membro(self):
        msg = types.SimpleNamespace(author=types.SimpleNamespace(id=42),
                                    channel=MockChannel())
        cache = {"42": {"canal_id": 100, "dinheiro": 250,
                        "polvora_atual": 70},
                 "43": {"canal_id": 100, "dinheiro": 999999}}
        texto = GLOBAL["_contexto_meta_442"](msg,cache)
        self.assertIn("250",texto)
        self.assertNotIn("999999",texto)
        msg.channel.id=101
        self.assertEqual(GLOBAL["_contexto_meta_442"](msg,cache),"")

    def test_memoria_separada_por_canal(self):
        self.assertIn("channel_id=$3",ASSISTENTE)
        self.assertIn("channel_id, pergunta, resposta",ASSISTENTE)

    def test_sem_execucao_administrativa(self):
        self.assertNotIn("await conn.execute(\"UPDATE metas",ASSISTENTE)
        self.assertNotIn("eval(",ASSISTENTE)

    def test_anuncio_oficial_reutiliza_texto_aprovado(self):
        self.assertIn("👑 SISTEMA DE INTELIGÊNCIA ATIVADO", ASSISTENTE)
        self.assertIn("Meu nome é **442**", ASSISTENTE)
        self.assertIn("Não precisa decorar comandos. Basta conversar comigo!", ASSISTENTE)
        for pergunta in ("442, como funciona a meta semanal?",
                         "442, quanto já depositei?",
                         "442, como faço um pedido?",
                         "442, quais são minhas pendências?"):
            self.assertIn(pergunta, ASSISTENTE)
        self.assertIn("Sistema online. À disposição da organização.", ASSISTENTE)

    def test_alerta_unico_e_mencao_condicional(self):
        self.assertIn('CHAVE_ANUNCIO_442 = "anuncio_oficial_442_v2"', ASSISTENTE)
        self.assertIn("pg_advisory_xact_lock", ASSISTENTE)
        self.assertIn('conteudo = "@everyone" if permissoes.mention_everyone else None', ASSISTENTE)
        self.assertIn("embed=embed_anuncio_442(bot)", ASSISTENTE)
        self.assertIn("ON CONFLICT(chave) DO NOTHING", ASSISTENTE)

    def test_integracao_sem_remover_eventos(self):
        self.assertIn("await bot.process_commands(message)",BOT)
        self.assertIn("await on_message_lavagem(message)",BOT)
        self.assertIn("await on_message_bau_ocr(message)",BOT)
        self.assertIn("await responder_assistente_442(",BOT)
        self.assertIn("await preparar_assistente_442(bot, db_pool, GUILD_ID)",BOT)
        self.assertIn("await apresentar_membro_442(member, pool_442)",BOT)

if __name__ == "__main__":
    unittest.main()
