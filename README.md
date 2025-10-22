# Introdução
* Projeto com objetivo de estudar mensageria com aplicações .net
* Tecnologias utilizadas:
  * Biblioteca DotPulsar
  * Apache pulsar
  * Apache pulsar manager
* Testar as seguintes implementações:
  * Produtor de mensagens
  * Consumidor de mensagens
  * Retentativa de conexão no consumidor
  * Como tratar mensagens de erro com DLQ

# Guia de início
* Executar comando `docker compose up` vai iniciar o 2 containers apache pulsar e pulsar manager
* Importar collection para postman
  * Nas collection, executar o `GET csrf token` , onde obterá uma key para adicionar um super usar na requisição `PUT add super user` (lembrar de colocar o valor do token nos locais corretos no Headers). Enfim teremos agora credenciais para acessar o Apache pulsar manager na URL `http://localhost:9527`
* Na pasta `src` teremos uma solução em .net com 2 executáveis: 
  * Producer.Pulsar
    * API com interface de comunicação REST, com somente 1 endpoint para gerar mensagens em determinado tópico do pulsar
      * No pulsar não é necessário criar os tópicos com antecedência, ao enviar uma mensagem, caso não exista, tópico é criado
  * Consumer.Pulsar
    * API com interface de comunicação via Pulsar, que se conecta a somente 1 tópico especificado via ENV e processa as mensagens produzidas via Produtor.
  