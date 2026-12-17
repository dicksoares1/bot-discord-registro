"""PATCH 046 — cotas globais PT/SUB, sexta sem dobro e botão do proprietário."""
import ast
import unittest
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "bot.py").read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)


def function(name):
    for node in TREE.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            return node
    raise AssertionError(f"Função {name} não encontrada")


CTX = {"timedelta": timedelta}
exec(compile(ast.Module(
    body=[function("montar_entregas_diarias_municao_v846")],
    type_ignores=[],
), "bot.py", "exec"), CTX)
dividir = CTX["montar_entregas_diarias_municao_v846"]


class TestPatch046(unittest.TestCase):
    def test_sintaxe_bot(self):
        compile(SOURCE, "bot.py", "exec")

    def test_10_mil_todos_dias_inclusive_sexta(self):
        # 18/12/2026 é sexta-feira.
        dias = dividir(30000, 0, date(2026, 12, 18), 10000, 10000)
        self.assertEqual([x["pt"] for x in dias], [10000, 10000, 10000])
        self.assertEqual(len(dias), 3)
        self.assertEqual(dias[0]["data_iso"], "2026-12-18")
        self.assertEqual(dias[0]["cotas"], 1)
        self.assertEqual([x["cota_inicio"] for x in dias], [1, 2, 3])

    def test_5_mil_8_mil_15_mil_e_20_mil(self):
        for qtd in (5000, 8000, 15000, 20000):
            with self.subTest(qtd=qtd):
                dias = dividir(qtd * 2 + 1000, 0, date(2026, 12, 18), qtd, 10000)
                self.assertEqual([x["pt"] for x in dias], [qtd, qtd, 1000])

    def test_limites_distintos_por_tipo(self):
        dias = dividir(25000, 17000, date(2026, 12, 18), 10000, 8000)
        self.assertEqual([x["pt"] for x in dias], [10000, 10000, 5000])
        self.assertEqual([x["sub"] for x in dias], [8000, 8000, 1000])

    def test_valores_nao_sumiram(self):
        pt, sub = 78987, 45678
        dias = dividir(pt, sub, date(2026, 12, 19), 7000, 3500)
        self.assertEqual(sum(x["pt"] for x in dias), pt)
        self.assertEqual(sum(x["sub"] for x in dias), sub)
        self.assertEqual([x["cotas"] for x in dias], [1] * len(dias))

    def test_1000_entregas_aceitas_sem_truncamento(self):
        dias = dividir(1000, 0, date(2026, 1, 1), 1, 1)
        self.assertEqual(len(dias), 1000)
        with self.assertRaises(ValueError):
            dividir(1001, 0, date(2026, 1, 1), 1, 1)

    def test_entrada_invalida(self):
        for args in ((0, 0, 8000, 8000), (-1, 20, 8000, 8000),
                     (10, 0, 0, 8000), (10, 0, 8000, 0)):
            with self.subTest(args=args), self.assertRaises(ValueError):
                dividir(args[0], args[1], date(2026, 12, 18), args[2], args[3])

    def test_configuracao_persistente_sem_cache(self):
        f = ast.get_source_segment(SOURCE, function("buscar_limites_diarios_municao_v846"))
        g = ast.get_source_segment(SOURCE, function("salvar_limites_diarios_municao_v846"))
        self.assertIn("vendas_limites_diarios_v846", f)
        self.assertIn("ON CONFLICT (id) DO NOTHING", f)
        self.assertIn("eh_proprietario_442(autor_id)", g)
        self.assertIn("UPDATE vendas_limites_diarios_v846", g)

    def test_botao_direto_e_apenas_proprietario(self):
        view = next(n for n in TREE.body
                    if isinstance(n, ast.ClassDef) and n.name == "CalculadoraView")
        metodo = next(n for n in view.body if isinstance(n, ast.AsyncFunctionDef)
                      and n.name == "editar_limites_diarios")
        src = ast.get_source_segment(SOURCE, metodo)
        self.assertIn("eh_proprietario_442(interaction.user.id)", src)
        self.assertIn("EditarLimiteDiarioMunicaoModalV846", src)
        self.assertIn(
            "calc_v846_editar_limites_diarios",
            ast.get_source_segment(SOURCE, view)
        )

    def test_modal_revalida_proprietario(self):
        modal = next(n for n in TREE.body
                     if isinstance(n, ast.ClassDef)
                     and n.name == "EditarLimiteDiarioMunicaoModalV846")
        submit = next(n for n in modal.body if isinstance(n, ast.AsyncFunctionDef)
                      and n.name == "on_submit")
        self.assertIn("eh_proprietario_442(interaction.user.id)",
                      ast.get_source_segment(SOURCE, submit))

    def test_venda_sem_regra_sexta_e_pedidos_legados_preservados(self):
        view = next(n for n in TREE.body if isinstance(n, ast.ClassDef)
                    and n.name == "VendaModal")
        metodo = next(n for n in view.body if isinstance(n, ast.AsyncFunctionDef)
                      and n.name == "on_submit")
        src = ast.get_source_segment(SOURCE, metodo)
        self.assertIn("buscar_limites_diarios_municao_v846()", src)
        self.assertIn("montar_entregas_diarias_municao_v846(", src)
        self.assertNotIn("16000 if is_friday else 8000", src)
        self.assertLess(src.index("montar_entregas_diarias_municao_v846"),
                        src.index("salvar_venda_db"))
        self.assertIn("entregas_json = json.dumps(entregas_lista)", src)
        self.assertIn("salvar_entrega_parcelada(", src)

    def test_painel_mostra_limites(self):
        src = ast.get_source_segment(SOURCE, function("enviar_painel_vendas"))
        self.assertIn("QUANTIDADES DIÁRIAS GLOBAIS", src)
        self.assertIn("inclusive sexta-feira", src)
        self.assertIn("CalculadoraView()", src)


if __name__ == "__main__":
    unittest.main()
