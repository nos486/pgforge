# Back up and restore

The cluster takes backups at night by itself and also keeps every change as it happens. As set up at first, the full backup runs on Sundays and smaller ones every night, at 01:00. This guide shows how to make sure that it works, and how to bring data back.

## 1. Take a backup and test it

Open the cluster and go to **Backups and restore** in the menu.

- [1] Press **Full backup**. Do this after the install and after every large change.
- [2] When it is done, press **Restore test**. It restores the backup apart from the real cluster and proves that it is good.
- [3] The result and the next time of every job are here. All of them should be ok.

![The backups and their results](backups)

Further down on this page, under **Disk space for the backups**, enter the size of your own data and press **Calculate** to see how much disk you need.

## 2. Keep the backups in a second place

If the backups are only on the controller server, they are all lost when its disk fails. In the tab **Second location**, name an S3 storage or a MinIO server and follow the steps on that page.

## 3. Bring the data back to a moment

Say someone deleted a table at 13:20 and you want the data of 13:19. Go to the tab **Point-in-time restore**.

- [1] Choose the time, a little before the mistake.
- [2] Press **Pre-check** to see that the backups cover that moment.
- [3] Choose the side instance. This is safe: the data opens in a separate copy and the real cluster is not touched.
- [4] Press **Start**.

![Restoring to a moment](restore)

When it is ready, the panel shows the command that connects to that copy. Take the missing data from it and then press **Drop side instance**.

> The choice "In place" takes the whole cluster back, and everything written after that moment is gone from the databases. Use it only when all the data is damaged. It needs a second approval.

## 4. Only one table or one database

In the tab **Tables and databases** you can back up one database or a few tables on their own and restore just those. They complement the full backup and do not replace it.

## Every now and then

- Look every week that the last backup and the last restore test are ok.
- [Set up the alerts](#monitoring), so that you hear about a backup that was not taken.
