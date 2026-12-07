"""PATCH 037 — testes essenciais de personalidade e integração."""
import ast
import hashlib
import pathlib
import re
import unittest

ROOT=pathlib.Path(__file__).resolve().parents[1]

def carregar_resenha():
    tree=ast.parse((ROOT/"vdr442_ia_resenha.py").read_text(encoding="utf-8"))
    names={"PROVOCACAO_442","CONTEXTO_NAO_PROVOCACAO_442","TERCEIROS_442","ALVO_TERCEIRO_442"}
    nodes=[n for n in tree.body if
        (isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id in names for t in n.targets))
        or (isinstance(n,ast.FunctionDef) and n.name=="resposta_resenha_442")]
    env={"re":re,"hashlib":hashlib}
    exec(compile(ast.Module(body=nodes,type_ignores=[]),"resenha","exec"),env)
    return env["resposta_resenha_442"]


class TestPatch037(unittest.TestCase):
    def test_sintaxe(self):
        for filename in ("vdr442_assistente.py","vdr442_ia_resenha.py",
                         "vdr442_ia_admin.py","vdr442_ia_resenha_mencao.py",
                         "vdr442_ia_dedupe.py","bot.py"):
            compile((ROOT/filename).read_text(encoding="utf-8"),filename,"exec")

    def test_rebate_grosseria(self):
        f=carregar_resenha()
        for frase in ("442 tu é burro", "442, bot inútil",
                      "tá mais pra burro artificial", "vai tomar no cu bot"):
            with self.subTest(frase=frase):
                self.assertIsNotNone(f(frase))

    def test_nao_rebate_pergunta_normal(self):
        f=carregar_resenha()
        for frase in ("442 qual é a meta da semana?",
                      "como corrigir um bot burro?",
                      "alguém disse vai tomar no cu",
                      "fala pro Leon se foder",
                      "442, marca <@467673818375389194> bot burro",
                      "442 quem é o Abobrinha?"):
            with self.subTest(frase=frase):
                self.assertIsNone(f(frase))

    def test_persistencia_permisoes(self):
        src=(ROOT/"vdr442_assistente.py").read_text(encoding="utf-8")
        self.assertIn("await reivindicar_mensagem_442(mensagem, pool)",src)
        self.assertIn("await receber_ordem_proprietario_442(",src)
        self.assertIn("await executar_resenha_dirigida_035(",src)
        self.assertIn("await executar_mencao_442(",src)
        self.assertIn("await responder_provocacao_442(",src)
        self.assertIn("nunca afirme ser humano",src)
        self.assertIn("não invente",src.lower())


if __name__=="__main__":
    unittest.main()
