"""PATCH 030 — uma bateria consolidada de verificações offline, sem APIs nem DB real."""
import ast
import asyncio
import pathlib
import re
import types
import unittest
from datetime import datetime, timedelta, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
ARQUIVOS = (
    "bot.py", "vdr442_assistente.py", "vdr442_ia_cerebro.py",
    "vdr442_ia_contexto.py", "vdr442_ia_acoes.py", "vdr442_ia_admin.py"
)


def carregar_padroes():
    arvore = ast.parse((ROOT / "vdr442_ia_cerebro.py").read_text(encoding="utf-8"))
    nomes = {
        "PADRAO_CONTINUACAO_442", "PADRAO_ATIVIDADE_442",
        "PADRAO_COMPARAR_442", "PADRAO_PAINEL_GERAL_442",
        "PADRAO_CAPACIDADES_442", "PADRAO_TENDENCIA_442",
        "PADRAO_PREFERENCIA_NATURAL_442", "PADRAO_CONFERIR_QUANTIDADE_039"
    }
    nos = [node for node in arvore.body if isinstance(node, ast.Assign)
           and any(isinstance(t, ast.Name) and t.id in nomes for t in node.targets)]
    espaco = {"re": re}
    exec(compile(ast.Module(body=nos, type_ignores=[]), "padrões", "exec"), espaco)
    return espaco


def carregar_funcao(nome, ambiente):
    arvore = ast.parse((ROOT / "vdr442_ia_cerebro.py").read_text(encoding="utf-8"))
    no = next(node for node in arvore.body
              if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
              and node.name == nome)
    exec(compile(ast.Module(body=[no], type_ignores=[]), "cérebro", "exec"), ambiente)
    return ambiente[nome]


class TestesCerebro030(unittest.TestCase):
    def test_sintaxe_todos_os_modulos(self):
        for arquivo in ARQUIVOS:
            compile((ROOT / arquivo).read_text(encoding="utf-8"), arquivo, "exec")

    def test_intencoes_contexto_papo_e_estilo(self):
        padroes = carregar_padroes()
        self.assertTrue(padroes["PADRAO_CONTINUACAO_442"].search("e qual cargo ele tem?"))
        self.assertTrue(padroes["PADRAO_ATIVIDADE_442"].search("ele faz compras?"))
        self.assertTrue(padroes["PADRAO_COMPARAR_442"].search("compara mês passado"))
        self.assertTrue(padroes["PADRAO_PAINEL_GERAL_442"].search("resumo geral da facção"))
        self.assertTrue(padroes["PADRAO_TENDENCIA_442"].search("por que as vendas caíram?"))
        self.assertTrue(padroes["PADRAO_CAPACIDADES_442"].search("o que você consegue fazer"))
        self.assertTrue(padroes["PADRAO_PREFERENCIA_NATURAL_442"].search(
            "prefiro que você responda mais direto"
        ))
        self.assertFalse(padroes["PADRAO_TENDENCIA_442"].search("quem é o Abobrinha?"))

    def test_memoria_contextual_resolve_ele(self):
        env = {
            "re": re,
            "discord": types.SimpleNamespace(
                HTTPException=Exception, NotFound=Exception, Forbidden=Exception
            ), "PADRAO_CONTINUACAO_442": carregar_padroes()["PADRAO_CONTINUACAO_442"],
            "PADRAO_ATIVIDADE_442": carregar_padroes()["PADRAO_ATIVIDADE_442"],
            "PADRAO_COMPARAR_442": carregar_padroes()["PADRAO_COMPARAR_442"],
            "PADRAO_CONFERIR_QUANTIDADE_039": carregar_padroes()["PADRAO_CONFERIR_QUANTIDADE_039"],
            "_alvo_consulta_442": lambda texto: None
        }
        alvo = types.SimpleNamespace(id=777)
        guild = types.SimpleNamespace(
            get_member=lambda uid: alvo if uid == 777 else None
        )
        msg = types.SimpleNamespace(guild=guild)
        async def ler(*args):
            return 777
        env["recuperar_assunto_cerebro_442"] = ler
        funcao = carregar_funcao("alvo_contextual_cerebro_442", env)
        self.assertIs(asyncio.run(funcao(None, msg, "e o que ele faz?")), alvo)
        self.assertIs(asyncio.run(funcao(None, msg, "compara mês passado")), alvo)
        self.assertIsNone(asyncio.run(funcao(None, msg, "boa tarde")),)

    def test_pronome_quem_e_ele_resolve_contexto(self):
        padroes = carregar_padroes()
        env = {
            "re": re,
            "discord": types.SimpleNamespace(
                HTTPException=Exception, NotFound=Exception, Forbidden=Exception
            ),
            "PADRAO_CONTINUACAO_442": padroes["PADRAO_CONTINUACAO_442"],
            "PADRAO_ATIVIDADE_442": padroes["PADRAO_ATIVIDADE_442"],
            "PADRAO_COMPARAR_442": padroes["PADRAO_COMPARAR_442"],
            "PADRAO_CONFERIR_QUANTIDADE_039": padroes["PADRAO_CONFERIR_QUANTIDADE_039"],
            "_alvo_consulta_442": lambda texto: (
                ("nome", "ele") if "quem é ele" in texto.lower() else None
            ),
            "_buscar_membro_cache_442": lambda *args: [],
        }
        membro = types.SimpleNamespace(id=777)
        msg = types.SimpleNamespace(
            guild=types.SimpleNamespace(get_member=lambda uid: membro)
        )
        async def recuperar(*args):
            return 777
        env["recuperar_assunto_cerebro_442"] = recuperar
        func = carregar_funcao("alvo_contextual_cerebro_442", env)
        self.assertIs(
            asyncio.run(func(None, msg, "quem é ele?")), membro
        )

    def test_comparacao_contagens_fake(self):
        env = {
            "re": re, "datetime": datetime, "timedelta": timedelta,
            "timezone": timezone,
            "LIMITE_CONTEXTO_442": 3600,
            "formatar_contagens_cerebro_442": lambda d: str(d),
        }
        chamadas = []
        async def fake(pool, user, inicio):
            chamadas.append((user, inicio))
            if len(chamadas) == 1:
                return {"vendas": 3, "compras": 2}, []
            return {"vendas": 8, "compras": 5}, []
        env["contagens_atividade_cerebro_442"] = fake
        funcao = carregar_funcao("comparar_atuacao_cerebro_442", env)
        membro = types.SimpleNamespace(id=99, display_name="Teste")
        resposta = asyncio.run(funcao(None, membro, "compara semana passada"))
        self.assertEqual(len(chamadas), 2)
        self.assertIn("'vendas': 5", resposta)
        self.assertIn("registros", resposta)

    def test_isolamento_administrativo_e_sem_mudancas_v2(self):
        assistente = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        cerebro = (ROOT / "vdr442_ia_cerebro.py").read_text(encoding="utf-8")
        admin = (ROOT / "vdr442_ia_admin.py").read_text(encoding="utf-8")
        self.assertIn("receber_ordem_proprietario_442(", assistente)
        self.assertIn("investigar_cerebro_442(", assistente)
        self.assertIn("eh_proprietario_442(msg.author.id)", cerebro)
        self.assertIn("interaction.user.id != self.owner_id", admin)
        self.assertNotIn("subprocess.", cerebro)
        self.assertNotIn("eval(", cerebro)
        self.assertNotIn("exec(", cerebro)
        self.assertNotIn("await membro.kick", cerebro)
        self.assertNotIn("atualizar_embed_meta(", cerebro)
        self.assertNotIn("from github import", cerebro)

    def test_nao_inventa_capacidades(self):
        texto = (ROOT / "vdr442_ia_cerebro.py").read_text(encoding="utf-8")
        self.assertIn("não invente", texto.lower())
        self.assertIn("somente leitura", texto.lower())
        self.assertIn("consultar_perfil_membro_442", texto)
        self.assertIn("sem inventar", texto.lower())
        self.assertIn("não permitem concluir", texto.lower())


if __name__ == "__main__":
    unittest.main()
