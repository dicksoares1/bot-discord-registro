"""PATCH 029 — testes de identificação e sessão, sem acesso real ao Discord."""
import ast
import pathlib
import re
import time
import unicodedata
import unittest
from types import SimpleNamespace

ROOT = pathlib.Path(__file__).resolve().parents[1]

def funcoes_puras():
    texto = (ROOT / "vdr442_ia_contexto.py").read_text(encoding="utf-8")
    arvore = ast.parse(texto)
    vars_ = {
        "SESSAO_SEGUNDOS_442", "_sessoes_442",
        "PADRAO_ENCERRAR_442", "PADRAO_PERGUNTA_MEMBRO_442",
        "PADRAO_INICIO_PERGUNTA_442", "PADRAO_ALVO_ID_442",
    }
    nomes = {
        "_normalizar_442", "_alvo_consulta_442", "_identidade_member_442",
        "_buscar_membro_cache_442", "_chave_sessao_442",
        "sessao_ativa_442", "iniciar_sessao_442",
        "encerrar_sessao_442", "quer_encerrar_442",
    }
    nos = []
    for x in arvore.body:
        if isinstance(x, ast.Assign) and any(
            isinstance(y, ast.Name) and y.id in vars_ for y in x.targets
        ):
            nos.append(x)
        elif isinstance(x, ast.FunctionDef) and x.name in nomes:
            nos.append(x)
    ambiente = {"re": re, "time": time, "unicodedata": unicodedata}
    exec(compile(ast.Module(body=nos, type_ignores=[]), "contexto", "exec"), ambiente)
    return ambiente

class TestarPatch029(unittest.TestCase):
    def test_sintaxe_todos_modulos(self):
        for nome in ("bot.py", "vdr442_assistente.py", "vdr442_ia_acoes.py",
                     "vdr442_ia_admin.py", "vdr442_ia_contexto.py"):
            compile((ROOT / nome).read_text(encoding="utf-8"), nome, "exec")

    def test_perguntas_membros(self):
        env = funcoes_puras()
        pergunta = env["_alvo_consulta_442"]
        self.assertEqual(pergunta("quem é o Aobobrinha?"), ("nome", "Aobobrinha"))
        self.assertEqual(pergunta("qual o cargo do Leon?"), ("nome", "Leon"))
        self.assertEqual(pergunta("quem é <@467673818375389194>?"),
                         ("id", "467673818375389194"))
        self.assertIsNone(pergunta("qual a meta da semana?"))

    def test_busca_por_apelido_e_cargo(self):
        env = funcoes_puras()
        obj = SimpleNamespace(
            id=101, nick="820 - Aobobrinha", display_name="820 - Aobobrinha",
            name="joao_teste", global_name="João"
        )
        guild = SimpleNamespace(members=[obj], get_member=lambda ident:
                                obj if ident == 101 else None)
        buscar = env["_buscar_membro_cache_442"]
        self.assertEqual(buscar(guild, "nome", "Aobobrinha"), [obj])
        self.assertEqual(buscar(guild, "nome", "aobobrinha"), [obj])
        self.assertEqual(buscar(guild, "id", "101"), [obj])
        self.assertEqual(buscar(guild, "nome", "outro nome"), [])

    def test_sessao_e_fim(self):
        env = funcoes_puras()
        msg = SimpleNamespace(
            guild=SimpleNamespace(id=42),
            channel=SimpleNamespace(id=90),
            author=SimpleNamespace(id=7)
        )
        env["iniciar_sessao_442"](msg)
        self.assertTrue(env["sessao_ativa_442"](msg))
        self.assertTrue(env["quer_encerrar_442"]("valeu"))
        self.assertTrue(env["quer_encerrar_442"]("para de responder"))
        self.assertFalse(env["quer_encerrar_442"]("valeu, mas me explica a meta"))
        env["encerrar_sessao_442"](msg)
        self.assertFalse(env["sessao_ativa_442"](msg))

    def test_perfil_operacional_sem_dados_financeiros(self):
        import asyncio
        from unittest.mock import AsyncMock
        texto = (ROOT / "vdr442_ia_contexto.py").read_text(encoding="utf-8")
        arvore = ast.parse(texto)
        func = next(
            node for node in arvore.body
            if isinstance(node, ast.AsyncFunctionDef)
            and node.name == "perfil_atuacao_442"
        )
        class Conexao:
            async def fetchval(self, query, uid):
                if "FROM vendas" in query:
                    return 4
                if "FROM compras" in query:
                    return 2
                return 0
        class Pool:
            class Contexto:
                async def __aenter__(self):
                    return Conexao()
                async def __aexit__(self, *args):
                    return False
            def acquire(self):
                return self.Contexto()
        env = {"asyncio": asyncio}
        exec(compile(ast.Module(body=[func], type_ignores=[]), "perfil", "exec"), env)
        resposta = asyncio.run(env["perfil_atuacao_442"](Pool(), SimpleNamespace(id=123)))
        self.assertIn("4", resposta)
        self.assertIn("vendas cadastradas", resposta)
        self.assertIn("compras registradas", resposta)
        self.assertNotIn("R$", resposta)
        self.assertIn("quantidade de registros NÃO é quantidade de itens", resposta)
        self.assertNotIn("DELETE FROM", texto)

    def test_preservacao_de_permissoes(self):
        a = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        c = (ROOT / "vdr442_ia_contexto.py").read_text(encoding="utf-8")
        self.assertIn("receber_ordem_proprietario_442(", a)
        self.assertIn("ativacao_continua_442(", a)
        # PATCH 030: o assistente usa o orquestrador, que delega ao módulo de perfis.
        cerebro = (ROOT / "vdr442_ia_cerebro.py").read_text(encoding="utf-8")
        self.assertIn("investigar_cerebro_442(", a)
        self.assertIn("consultar_perfil_membro_442(", cerebro)
        self.assertNotIn("member.kick(", c)
        self.assertNotIn("member.add_roles(", c)
        self.assertNotIn("eval(", c)

if __name__ == "__main__":
    unittest.main()
