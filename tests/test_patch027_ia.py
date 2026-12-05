"""PATCH 027: validação estática e testes de roteamento de intenção.
Não requer credenciais, banco de dados nem conexão com Discord.
"""
import ast
import pathlib
import re
import types
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def carregar_definicoes(caminho, nomes):
    arvore = ast.parse((ROOT / caminho).read_text(encoding="utf-8"), filename=caminho)
    nos = []
    for no in arvore.body:
        if isinstance(no, ast.FunctionDef) and no.name in nomes:
            nos.append(no)
    assert len(nos) == len(nomes), (caminho, nomes)
    espaco = {"re": re}
    exec(compile(ast.Module(body=nos, type_ignores=[]), caminho, "exec"), espaco)
    return espaco


class TestePatch027(unittest.TestCase):
    def test_arquivos_python_compilam(self):
        for caminho in ("vdr442_assistente.py", "vdr442_ia_acoes.py", "bot.py"):
            texto = (ROOT / caminho).read_text(encoding="utf-8")
            compile(texto, caminho, "exec")

    def test_interpretacao_diagnostico_e_memoria(self):
        texto = (ROOT / "vdr442_ia_acoes.py").read_text(encoding="utf-8")
        arvore = ast.parse(texto)
        nomes = {"PADRAO_DIAGNOSTICO_442", "PADRAO_CONTEXTO_OPERACAO_442",
                 "PADRAO_MEMORIZAR_442", "PADRAO_SEGREDO_442", "PADRAO_STATUS_META_442"}
        atribuicoes = [
            no for no in arvore.body
            if isinstance(no, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id in nomes for t in no.targets)
        ]
        funcoes = [
            no for no in arvore.body
            if isinstance(no, ast.FunctionDef)
            and no.name in ("intencao_diagnostico_442", "nota_memoria_442", "intencao_status_meta_442")
        ]
        espaco = {"re": re}
        exec(compile(ast.Module(body=atribuicoes + funcoes, type_ignores=[]),
                     "vdr442_ia_acoes.py", "exec"), espaco)
        diagnostico = espaco["intencao_diagnostico_442"]
        memorizar = espaco["nota_memoria_442"]
        metas = espaco["intencao_status_meta_442"]

        self.assertTrue(diagnostico("consegue me enviar o log do pq nao conseguiu"))
        self.assertTrue(diagnostico("por que a limpeza não conseguiu terminar?"))
        self.assertFalse(diagnostico("qual a meta da semana?"))
        self.assertEqual(memorizar("lembre que prefiro respostas curtas"),
                         "prefiro respostas curtas")
        self.assertEqual(memorizar("lembre que minha senha é 123"), "")
        self.assertIsNone(memorizar("qual é meu saldo?"))
        self.assertTrue(metas("442 quanto já depositei?"))
        self.assertTrue(metas("qual minha meta?"))
        self.assertFalse(metas("como faço registro?"))

    def test_paineis_individuais_nao_referenciados_pelo_patch(self):
        texto = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        self.assertNotIn("editar_painel_meta_v2", texto)
        self.assertIn("consultar_diagnostico_442", texto)
        self.assertIn("ler_notas_442", texto)


if __name__ == "__main__":
    unittest.main()
