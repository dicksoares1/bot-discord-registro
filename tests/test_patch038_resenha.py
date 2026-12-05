"""PATCH 038: regressão da frase real '442 vai pra porra'."""
import ast
import hashlib
import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def importar_parser():
    arvore = ast.parse((ROOT / "vdr442_ia_resenha.py").read_text(encoding="utf-8"))
    nomes = {"PROVOCACAO_442", "CONTEXTO_NAO_PROVOCACAO_442",
             "TERCEIROS_442", "ALVO_TERCEIRO_442"}
    nodes = [
        n for n in arvore.body if (
            isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id in nomes for t in n.targets)
        ) or (isinstance(n, ast.FunctionDef) and n.name == "resposta_resenha_442")
    ]
    env = {"re": re, "hashlib": hashlib}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "resenha", "exec"), env)
    return env["resposta_resenha_442"]


class TestarPatch038(unittest.TestCase):
    def test_sintaxe(self):
        for caminho in ("bot.py", "vdr442_assistente.py", "vdr442_ia_resenha.py",
                        "vdr442_ia_dedupe.py", "vdr442_ia_admin.py"):
            compile((ROOT / caminho).read_text(encoding="utf-8"), caminho, "exec")

    def test_provocacoes_comuns(self):
        responder = importar_parser()
        for texto in ("vai pra porra", "442 vai pra porra", "vai para a porra",
                      "442 vai tomar no cu", "442 vsf", "442 bot burro"):
            with self.subTest(texto=texto):
                resultado = responder(texto)
                self.assertIsNotNone(resultado)
                self.assertNotIn("se quiser ajuda", resultado.casefold())
                self.assertNotIn("desculpa", resultado.casefold())
                self.assertTrue(any(palavra in resultado.casefold()
                                    for palavra in ("porra", "cu", "foder")))

    def test_mensagens_normais_seguem_ia(self):
        responder = importar_parser()
        for texto in ("442 qual a meta?", "como resolver esse problema?",
                      "alguém disse vai pra porra",
                      "fala pro Leon ir pra porra",
                      "442 marca <@467673818375389194> bot burro"):
            with self.subTest(texto=texto):
                self.assertIsNone(responder(texto))

    def test_rota_antes_do_modelo(self):
        texto = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        self.assertLess(texto.index("await responder_provocacao_442(mensagem, pergunta)"),
                        texto.index("await investigar_cerebro_442("))
        self.assertIn("await reivindicar_mensagem_442(mensagem, pool)", texto)
        self.assertIn("await receber_ordem_proprietario_442(", texto)


if __name__ == "__main__":
    unittest.main()
