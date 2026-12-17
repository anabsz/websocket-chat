# Ctrl Chat com Middleware Orientado a Mensagens

Projeto acadêmico de Sistemas Distribuídos que estende o Ctrl Chat com RabbitMQ, utilizando o paradigma **Publicar-Assinar (Publish/Subscribe)**.

## Arquitetura

O servidor WebSocket recebe as mensagens dos usuários e publica eventos `message.created` no exchange `chat.events` do tipo `fanout`.

O RabbitMQ entrega uma cópia de cada evento para cada fila vinculada:

- `chat.messages`: o Chat Subscriber distribui a mensagem aos usuários conectados por WebSocket.
- `chat.moderation`: o Moderation Subscriber realiza uma verificação simples de termos configurados e registra o resultado no terminal.

Cada assinante possui sua própria fila. Por isso, ambos recebem o mesmo evento, independentemente um do outro. O projeto não utiliza banco de dados.

## Requisitos

- Python 3.10 ou superior.
- Docker Desktop com Docker Compose.

## Instalação

1. Crie e ative um ambiente virtual:

   **Windows (PowerShell):**

   ```powershell
   python -m venv .venv
   .venv\Scripts\Activate.ps1
   ```

   **Linux/macOS:**

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

2. Instale as dependências:

   ```bash
   pip install -r requirements.txt
   ```

3. Inicie o RabbitMQ:

   ```bash
   docker compose up -d
   ```

4. Execute a aplicação:

   ```bash
   python run.py
   ```

5. Acesse o chat em `http://localhost:5000`.

O servidor WebSocket e os dois assinantes são iniciados junto com a aplicação. Abra o chat em duas abas ou navegadores para trocar mensagens.

## Painel do RabbitMQ

- URL: `http://localhost:15672`
- Usuário: `chat_user`
- Senha: `chat_password`

Na aba **Exchanges**, procure `chat.events`. Na aba **Queues**, procure `chat.messages` e `chat.moderation`.

## Demonstração do Publish/Subscribe

1. Inicie o RabbitMQ e a aplicação.
2. Envie uma mensagem pelo chat.
3. Observe o terminal: o publicador registra o evento e os dois assinantes registram o recebimento com o mesmo ID de evento.
4. No painel do RabbitMQ, observe as duas filas vinculadas ao exchange `chat.events`.

### Adicionar um novo assinante

O arquivo `app/subscribers/statistics_subscriber.py` é um exemplo independente de novo assinante. Com o RabbitMQ e o chat em execução, abra outro terminal na raiz do projeto e execute:

```bash
python -m app.subscribers.statistics_subscriber
```

O novo assinante cria sua própria fila e a vincula ao mesmo exchange. Não é necessário alterar o publicador. Ele receberá os eventos publicados depois que sua fila estiver vinculada.

## Encerramento

- Encerre a aplicação com `Ctrl+C`.
- Para parar o RabbitMQ:

  ```bash
  docker compose down
  ```

Para remover também os dados persistidos pelo container (se houver):

```bash
docker compose down -v
```

## Observações

- A moderação é demonstrativa: verifica os termos definidos em `BLOCKED_TERMS` e registra alertas no terminal. Ela não bloqueia nem remove mensagens do chat.
- O usuário e a senha definidos no Compose são credenciais locais para desenvolvimento acadêmico. Não devem ser reutilizados em ambientes públicos.
