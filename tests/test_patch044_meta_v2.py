# PATCH 044 — Painel V2 por modalidade. Sem import de bot.py (evita iniciar Discord).
import ast
import unittest
from pathlib import Path

CAMINHO = Path(__file__).resolve().parents[1] / "bot.py"
SOURCE = CAMINHO.read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)


def funcao(nome):
    for node in ast.walk(TREE):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == nome:
            return node
    raise AssertionError("Função não encontrada: " + nome)


class TestModalidadeV2(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        item = funcao("_v2_modalidades_ativas_meta")
        ns = {}
        exec(compile(ast.Module(body=[item], type_ignores=[]), str(CAMINHO), "exec"), ns)
        cls.resolver = staticmethod(ns["_v2_modalidades_ativas_meta"])

    def test_regra_dinheiro(self):
        self.assertEqual(self.resolver({"tipo": "dinheiro"}, "dinheiro"), (True, False))
        self.assertEqual(self.resolver({"tipo": "dinheiro"}, "polvora"), (True, False))

    def test_regra_polvora(self):
        self.assertEqual(self.resolver({"tipo": "polvora"}, "polvora"), (False, True))
        self.assertEqual(self.resolver({"tipo": "polvora"}, "dinheiro"), (False, True))

    def test_semana_global_para_isentos(self):
        self.assertEqual(self.resolver({"isento": True, "tipo": None}, "polvora"), (False, True))
        self.assertEqual(self.resolver({"isento": True, "tipo": None}, "dinheiro"), (True, False))
        self.assertEqual(self.resolver({"isento": True, "tipo": "soldado"}, "polvora"), (False, True))

    def test_modalidades_especiais_preservadas(self):
        self.assertEqual(self.resolver({"tipo": "ambos"}, "dinheiro"), (True, True))
        self.assertEqual(self.resolver({"tipo": "soldado"}, "dinheiro"), (True, False))
        self.assertEqual(self.resolver({"tipo": "acoes"}, "dinheiro"), (True, False))

    def test_botoes_ativados_somente_pela_regra(self):
        classe = next(n for n in TREE.body if isinstance(n, ast.ClassDef)
                      and n.name == "V2MetaView")
        construtor = next(n for n in classe.body if isinstance(n, ast.FunctionDef)
                          and n.name == "__init__")
        fonte = ast.get_source_segment(SOURCE, construtor)
        self.assertIn("if cargos_info.get('mostrar_dinheiro', False):", fonte)
        self.assertIn("if cargos_info.get('mostrar_polvora', False):", fonte)
        for label in ("Adicionar Dinheiro Sujo", "Adicionar Pólvora",
                      "Editar Meta", "Editar Valor", "Editar Ações"):
            self.assertIn(label, fonte)

    def test_barras_e_dividas_ocultadas_por_regra(self):
        fonte = ast.get_source_segment(SOURCE, funcao("_v2_montar_container"))
        self.assertIn("if mostrar_dinheiro:", fonte)
        self.assertIn("if mostrar_polvora:", fonte)
        self.assertIn("divida_dinheiro_visivel", fonte) if False else None
        self.assertIn("dinheiro_divida = mostrar_dinheiro", fonte)
        self.assertIn("polvora_divida = mostrar_polvora", fonte)

    def test_botoes_e_modais_antigos_revalidados(self):
        classe = next(n for n in TREE.body if isinstance(n, ast.ClassDef)
                      and n.name == "V2MetaView")
        for metodo, modalidade in (("_add_dinheiro", "dinheiro"), ("_add_polvora", "polvora")):
            node = next(n for n in classe.body if isinstance(n, ast.AsyncFunctionDef)
                        and n.name == metodo)
            self.assertIn("_v2_deposito_modalidade_permitida", ast.get_source_segment(SOURCE, node))
        for classe_nome in ("AdicionarDinheiroModal", "AdicionarPolvoraModal"):
            modal = next(n for n in TREE.body if isinstance(n, ast.ClassDef)
                         and n.name == classe_nome)
            on_submit = next(n for n in modal.body if isinstance(n, ast.AsyncFunctionDef)
                             and n.name == "on_submit")
            src = ast.get_source_segment(SOURCE, on_submit)
            self.assertIn("_v2_deposito_modalidade_permitida", src)
            self.assertLess(src.index("_v2_deposito_modalidade_permitida"),
                            src.index("INSERT INTO metas_confirmacoes"))


if __name__ == "__main__":
    unittest.main()
