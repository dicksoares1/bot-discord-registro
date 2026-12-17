"""PATCH 048 — atividade semanal real por apelido, sem @."""
import asyncio
import ast
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import vdr442_ia_atividade_semanal as mod

ROOT = Path(__file__).resolve().parents[1]


class TestParser048(unittest.TestCase):
    def test_frase_do_print_sem_mencao(self):
        self.assertEqual(
            mod.analisar_pedido_atividade_048(
                "queria saber se o abobrinha trabalhou essa semana"
            )[0],
            "abobrinha"
        )

    def test_followup_sem_nome(self):
        pedido = mod.analisar_pedido_atividade_048(
            "tipo, se fez vendas, você pode olhar isso não pode? "
            "se fez galpões, ações, se fez deposito de meta"
        )
        self.assertEqual(pedido[0], "")

    def test_nome_composto_sem_mention(self):
        self.assertEqual(
            mod.analisar_pedido_atividade_048(
                "o Delair Pereira trabalhou essa semana?"
            )[0],
            "Delair Pereira"
        )

    def test_sem_invocar_acoes(self):
        for texto in ("apaga a meta do Dreck", "manda mensagem pro abobrinha",
                      "deposita pra ele", "exclui o canal do abobrinha"):
            with self.subTest(texto=texto):
                self.assertIsNone(mod.analisar_pedido_atividade_048(texto))

    def test_semana_bahia_segunda(self):
        referencia = datetime(2026, 12, 17, 10, 0, tzinfo=ZoneInfo("America/Bahia"))
        inicio, fim, periodo = mod.periodo_atividade_048(
            "abobrinha trabalhou essa semana?", referencia
        )
        self.assertEqual(inicio, datetime(2026, 12, 14))
        self.assertEqual(fim, datetime(2026, 12, 17, 10))
        self.assertEqual(periodo, "esta semana")
        anterior, limite, nome = mod.periodo_atividade_048(
            "semana passada", referencia
        )
        self.assertEqual(anterior, datetime(2026, 12, 7))
        self.assertEqual(limite, datetime(2026, 12, 14))

    def test_fontes_sql_fixos_e_confirmacoes(self):
        sql = dict(mod.SQL_ATIVIDADE_048)
        self.assertEqual(len(sql), 6)
        self.assertIn("TO_DATE(data", sql["vendas"])
        self.assertIn("participantes_acoes", sql["acoes"])
        self.assertIn("LOWER(status)", sql["metas"])
        self.assertIn("data_confirmacao", sql["metas"])
        self.assertIn("producoes_finalizadas", sql["galpoes"])

    def test_zero_nao_prova_ausencia(self):
        membro = SimpleNamespace(display_name="Abobrinha")
        inicio = datetime(2026, 12, 14)
        fim = datetime(2026, 12, 17)
        texto = mod.montar_resumo_atividade_048(
            membro, inicio, fim, "esta semana",
            {"vendas": 0, "acoes": 0}, ["metas"]
        )
        self.assertIn("não prova que ele não trabalhou", texto)
        self.assertIn("Fontes que não consegui consultar", texto)

    def test_route_antes_da_ia(self):
        src = (ROOT / "vdr442_assistente.py").read_text(encoding="utf8")
        ast.parse(src)
        self.assertLess(src.index("if await responder_atividade_semanal_048("),
                        src.index("await investigar_cerebro_442("))


class FakeConn:
    def __init__(self):
        self.sql = []

    async def fetchval(self, sql, *args):
        self.sql.append((sql, args))
        if "FROM vendas" in sql:
            return 3
        if "FROM metas_confirmacoes" in sql:
            return 2
        return 0


class FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return FakeAcquire(self.conn)


class TestFluxo048(unittest.IsolatedAsyncioTestCase):
    async def test_vulgo_do_cadastro_sem_arroba(self):
        membro = SimpleNamespace(
            id=123456789012345678, display_name="13420 - Membro RP"
        )
        registro = {
            "user_id": str(membro.id),
            "nome": "Fulano RP",
            "vulgo": "Abobrinha",
        }
        class RegConn:
            async def fetch(self, sql, *args):
                self.args = args
                return [registro]
        conn = RegConn()
        guild = SimpleNamespace(get_member=lambda uid: membro if uid == membro.id else None)
        encontrado, candidatos, erro = await mod.localizar_vulgo_registro_048(
            guild, FakePool(conn), "abobrinha"
        )
        self.assertEqual(encontrado.id, membro.id)
        self.assertEqual(conn.args, ("%abobrinha%",))
        self.assertEqual(candidatos, [])

    async def test_vulgo_ambiguo_nao_escolhe_arbitrariamente(self):
        rows = [
            {"user_id": "123456789012345678", "nome": "", "vulgo": "Abobrinha"},
            {"user_id": "223456789012345678", "nome": "", "vulgo": "Abobrinha"},
        ]
        class RegConn:
            async def fetch(self, sql, *args):
                return rows
        guild = SimpleNamespace(
            get_member=lambda uid: SimpleNamespace(id=uid, display_name=f"Membro {uid}")
        )
        encontrado, candidatos, erro = await mod.localizar_vulgo_registro_048(
            guild, FakePool(RegConn()), "abobrinha"
        )
        self.assertIsNone(encontrado)
        self.assertEqual(len(candidatos), 2)

    async def test_consulta_sql_real_parametrizada(self):
        conn = FakeConn()
        dados, falhas = await mod.consultar_atividade_registros_048(
            FakePool(conn), 123456789012345678,
            datetime(2026, 12, 14), datetime(2026, 12, 17)
        )
        self.assertEqual(dados["vendas"], 3)
        self.assertEqual(dados["metas"], 2)
        self.assertEqual(falhas, [])
        self.assertEqual(len(conn.sql), 6)
        self.assertTrue(all(args[0] == "123456789012345678"
                            for _, args in conn.sql))

    async def test_apelido_sem_arroba_e_resposta(self):
        membro = SimpleNamespace(
            id=123456789012345678, display_name="13420 - Abobrinha"
        )
        guild = SimpleNamespace(id=12345, get_member=lambda uid: membro)
        msg = SimpleNamespace(
            guild=guild,
            author=SimpleNamespace(id=999999999999999999),
            channel=SimpleNamespace(id=3456),
            reply=AsyncMock(),
        )
        dados = {"vendas": 3, "galpoes": 1, "acoes": 2, "metas": 1, "bau": 0,
                 "municoes": 1}
        with patch.object(mod, "eh_proprietario_442", return_value=True), \
             patch.object(mod, "resolver_identidade_442",
                          new=AsyncMock(return_value=(membro, [], None))), \
             patch.object(mod, "consultar_atividade_registros_048",
                          new=AsyncMock(return_value=(dados, []))), \
             patch.object(mod, "lembrar_assunto_cerebro_442",
                          new=AsyncMock(return_value=True)):
            tratado = await mod.responder_atividade_semanal_048(
                msg, object(), "queria saber se o abobrinha trabalhou essa semana"
            )
        self.assertTrue(tratado)
        saida = msg.reply.await_args.args[0]
        self.assertIn("3", saida)
        self.assertIn("Abobrinha", saida)
        self.assertIn("Ações", saida)

    async def test_continuacao_usa_membro_anterior(self):
        membro = SimpleNamespace(id=123456789012345678, display_name="Abobrinha")
        guild = SimpleNamespace(id=12345, get_member=lambda uid: membro)
        msg = SimpleNamespace(
            guild=guild, author=SimpleNamespace(id=999999999999999999),
            channel=SimpleNamespace(id=3456), reply=AsyncMock()
        )
        with patch.object(mod, "eh_proprietario_442", return_value=True), \
             patch.object(mod, "recuperar_assunto_cerebro_442",
                          new=AsyncMock(return_value=membro.id)), \
             patch.object(mod, "consultar_atividade_registros_048",
                          new=AsyncMock(return_value=({"vendas": 2}, []))), \
             patch.object(mod, "lembrar_assunto_cerebro_442",
                          new=AsyncMock(return_value=True)):
            ok = await mod.responder_atividade_semanal_048(
                msg, object(), "tipo, se fez vendas, galpões, ações ou depósitos de meta"
            )
        self.assertTrue(ok)
        self.assertIn("Abobrinha", msg.reply.await_args.args[0])


if __name__ == "__main__":
    unittest.main()
