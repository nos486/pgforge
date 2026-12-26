# Monitor the cluster and get alerts

This guide shows how to make the panel tell you about a failure, and where to look when it does.

## 1. Set up the alerts

Until you do this, alerts are only shown in the panel and are sent to nobody. Open the cluster, go to **Monitoring** in the menu and open the tab **Alert settings**. One of these ways is enough:

- [1] For e-mail, enter the recipients, the mail server and the sender address.
- [2] For a Telegram bot, or a messenger with the same API, enter the chat id and the bot token. For another messenger, enter its API address too.
- [3] Press **Save**.
- [4] Press **Send a test alert** and see that the message really arrives.

![Setting up who receives the alerts](alert-settings)

The controller server must be able to reach the mail server or the messenger.

## 2. When something is wrong, start here

Under **Monitoring**, open the tab **Services**.

- [1] Can applications write and read? Both should be green.
- [2] The active alerts. Press the name of an alert to open its explanation and what to do. With **Silence...** you can quiet an alert you already know about for a while.
- [3] Which service runs on which server. A cell that is not green shows where the problem is.

![Health of the services](services)

## 3. See that the servers are not full or slow

The tab **Servers** shows the use of CPU, memory and disk over time.

- [1] Change the time span to see the trend of several days.

![Load of the servers](load)

- **Fullest disk** matters most. When it passes 85%, add space before it is full. In this picture `pg-2` has got there.
- **Replication delay** says how far the replicas are behind. It should stay low.

## 4. See what is left to do

The page **Production readiness** checks everything and says what is missing, why it matters and how to solve it. Start at the top.

![The readiness list of a cluster](readiness)

## Where to look for what

| Question | Place |
| --- | --- |
| What happened last night? | **Monitoring**, tab **Alert history** |
| Who is connected? | **Monitoring**, tab **Connections** |
| Which query is slow? | **Activity and queries**, tab **Query insights** |
| What is locked? | **Activity and queries**, tab **Activity and locks** |
| The state of all clusters together | **Clusters** and **Alerts** |
