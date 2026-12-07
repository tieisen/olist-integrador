// Valida usuário com permissão em todas as empresas
var query = getQuery();
query.setParam("CODUSU", getUsuarioLogado());
query.nativeSelect("SELECT COUNT(*) AS VAL FROM TGFCER WHERE CHAVE = {CODUSU} AND CODREGRA = 23 AND ATIVO = 'S' ");

while (query.next()) {
    var usuarioTodasEmpresas = query.getInt("VAL");
}

// Valida usuário com permissão por empresa
query.setParam("CODUSU", getUsuarioLogado());
query.nativeSelect("SELECT NVL(CODEMP, 0) AS CODEMP FROM TSIUSU WHERE CODUSU = {CODUSU}");

while (query.next()) {
    var empresaUsuario = query.getInt("CODEMP");
}

var validarEmpresaCodigo = (Number(getParam("Empresa")) === 1) ? 1 :
                           (Number(getParam("Empresa")) === 2) ? 4 :
                           (Number(getParam("Empresa")) === 3) ? 3 : 0;

var empresaCodigo = (Number(getParam("Empresa")) === 1) ? 31 :
                    (Number(getParam("Empresa")) === 2) ? 21 :
                    (Number(getParam("Empresa")) === 3) ? 31423 : 0;
                    
var empresaNome = (empresaCodigo === 31) ? "Storya" :
                  (empresaCodigo === 21) ? "Outbeauty" : 
                  (empresaCodigo === 31423) ? "Compre Batom" : "";

var nunota = getParam("Nota")

if (usuarioTodasEmpresas === 0 && empresaUsuario !== validarEmpresaCodigo) {
    mostraErro("Usuário sem permissão baixar a nota na " + empresaNome);
} else {
    // Verifica os pedidos pendentes de faturamento
    query.setParam("NUNOTA", nunota)
    query.setParam("CODEMP", validarEmpresaCodigo)
    query.nativeSelect("SELECT COUNT(*) AS VAL FROM TGFCAB WHERE CODTIPOPER = 1419 AND CODEMP = {CODEMP} AND PENDENTE = 'S' AND STATUSNOTA = 'L' AND STATUSNFE = 'V'");
    
    while (query.next()) {
        var notaExistente = query.getInt("VAL");
    }

    if (notaExistente === 0){
        mostraErro("Nota não encontrada");   
    } else {
        // Faz requisição no integrador        
        confirmar("Realizar baixa", "Deseja realizar a baixa da nota " + nunota + " da empresa " + empresaNome + " no Sankhya?", 1);
        var JavaImporter = new JavaImporter(
            java.net.URL,
            java.net.HttpURLConnection,
            java.io.OutputStreamWriter,
            java.io.BufferedReader,
            java.io.InputStreamReader
        );

        with (JavaImporter) {
            var link = 'http://192.168.0.166:8280';
            var body = '{"codemp":' + empresaCodigo + ', "nunota": ' + nunota + '}';

            if (link && body) {
                var url = link + "/notas/baixa";

                try {
                    var urlObj = new URL(url);
                    var connection = urlObj.openConnection();
                    connection.setRequestMethod("POST");
                    connection.setRequestProperty("Content-Type", "application/json");
                    connection.setDoOutput(true);

                    var os = connection.getOutputStream();
                    var osWriter = new OutputStreamWriter(os, "UTF-8");
                    osWriter.write(body);
                    osWriter.flush();
                    osWriter.close();
                    os.close();

                    var responseCode = connection.getResponseCode();

                    var inputStream = (responseCode >= 400) ? connection.getErrorStream() : connection.getInputStream();
                    if (inputStream === null) {
                        throw new Error("Resposta nula, código de resposta: " + responseCode);
                    }

                    var br = new BufferedReader(new InputStreamReader(inputStream));
                    var responseLine;
                    var response = '';
                    while ((responseLine = br.readLine()) != null) {
                        response += responseLine;
                    }
                    br.close();

                    var respostaStr = String(response).trim();
                    var sucesso = false;
                    var detalheErro = null;

                    try {
                        var jsonResp = JSON.parse(respostaStr);
                        if (jsonResp === true) {
                            sucesso = true;
                        } else if (jsonResp.detail) {
                            detalheErro = jsonResp.detail.exception;
                        }
                    } catch (err) {
                        sucesso = (respostaStr === "true");
                    }

                    if (sucesso) {
                        mensagem = "Baixa da nota " + nunota + " realizado com sucesso!";
                    } else {
                        mostraErro(
                            "Erro ao gerar a baixa da nota:" + detalheErro
                        );
                    }

                } catch (e) {
                    mostraErro(e.message);
                }
            } else {
                mostraErro("Dados insuficientes.");
            }
        }
    }
}