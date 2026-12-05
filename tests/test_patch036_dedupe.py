"""PATCH 036: cada mensagem recebe somente uma resposta, inclusive entre instâncias."""
import ast
import asyncio
import pathlib
import types
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def carregar_reivindicacao():
    origem=(ROOT/"vdr442_ia_dedupe.py").read_text(encoding="utf8")
    tree=ast.parse(origem)
    ids={"_trava_local_036","_processadas_local_036",
         "_ultima_limpeza_036","_TTL_LOCAL_036"}
    nodes=[node for node in tree.body if
           (isinstance(node,ast.Assign) and any(
               isinstance(t,ast.Name) and t.id in ids for t in node.targets))
           or (isinstance(node,ast.AsyncFunctionDef)
               and node.name=="reivindicar_mensagem_442")]
    import logging, time
    ctx={"asyncio":asyncio,"time":time,"log":logging.getLogger("test_dedupe")}
    exec(compile(ast.Module(body=nodes,type_ignores=[]),"dedupe","exec"),ctx)
    return ctx["reivindicar_mensagem_442"]


class ConnFake:
    def __init__(self):
        self.ids=set()
        self.insert_calls=0
    async def execute(self, query,*args):
        return "OK"
    async def fetchval(self,query,guild_id,message_id):
        self.insert_calls+=1
        key=(guild_id,message_id)
        if key in self.ids:
            return None
        self.ids.add(key)
        return message_id


class PoolFake:
    def __init__(self,conn):
        self.conn=conn
    def acquire(self):
        conn=self.conn
        class Context:
            async def __aenter__(self):
                return conn
            async def __aexit__(self,*args):
                return False
        return Context()


class TestPatch036(unittest.TestCase):
    def test_sintaxe(self):
        for filename in (
            "bot.py","vdr442_assistente.py","vdr442_ia_dedupe.py",
            "vdr442_ia_canais.py","vdr442_ia_resenha_mencao.py",
            "vdr442_ia_admin.py"
        ):
            compile((ROOT/filename).read_text(encoding="utf8"),filename,"exec")

    def test_atomicidade_e_isolamento(self):
        async def executar():
            claim=carregar_reivindicacao()
            db=ConnFake()
            pool=PoolFake(db)
            guild=types.SimpleNamespace(id=123)
            msg=types.SimpleNamespace(guild=guild,id=999)
            # Duas chamadas simultâneas da mesma instância.
            resposta=await asyncio.gather(claim(msg,pool),claim(msg,pool))
            self.assertEqual(resposta.count(True),1)
            self.assertEqual(resposta.count(False),1)
            outro=types.SimpleNamespace(guild=guild,id=1000)
            self.assertTrue(await claim(outro,pool))
            self.assertEqual(db.insert_calls,2)
        asyncio.run(executar())

    def test_banco_bloqueia_instancia_diferente(self):
        src=(ROOT/"vdr442_ia_dedupe.py").read_text(encoding="utf8")
        self.assertIn("PRIMARY KEY(guild_id, mensagem_id)",src)
        self.assertIn("ON CONFLICT(guild_id, mensagem_id) DO NOTHING",src)
        self.assertIn("RETURNING mensagem_id",src)
        self.assertIn("INSERT INTO vdr442_ia_respostas_unicas_036",src)
        self.assertIn("INTERVAL '3 days'",src)

    def test_reivindica_antes_de_responder_e_de_comando(self):
        src=(ROOT/"vdr442_assistente.py").read_text(encoding="utf8")
        self.assertIn("from vdr442_ia_dedupe import reivindicar_mensagem_442",src)
        claim=src.index("if not await reivindicar_mensagem_442(mensagem, pool):")
        self.assertLess(claim,src.index("pergunta = _pergunta_442(mensagem,bot.user)",claim))
        self.assertLess(claim,src.index("await receber_ordem_proprietario_442(",claim))
        self.assertLess(claim,src.index("await executar_resenha_dirigida_035(",claim))
        self.assertLess(claim,src.index("await executar_mencao_442(",claim))


if __name__=="__main__":
    unittest.main()
