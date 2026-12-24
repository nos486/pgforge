# Create a database and connect an application

This guide creates a user and a database and gives the application its connection string. Open the cluster from the page **Clusters** to see its menu.

## 1. Add the user and the database

Go to **Databases and users** in the menu and open **Edit users and databases**.

- [1] Press **Add user** and enter a name, for example `reports`.
- [2] Press **Add database**, enter its name, and put that user in the column **Owner**.
- [3] Press **Save as new version**. The panel asks for a short reason for every change.
- [4] Press **Sync now**, so that the user and the database are really created.

![Adding a user and a database](database-add)

## 2. Get the password

- [1] Press **New password** in the row of the user.
- [2] Copy the password right away; it is shown only once.

![Getting the password of a user](password)

If an application already uses this user, it needs the new password in its settings.

## 3. Connect the application

Go to **Overview** and find the section **How to connect**.

- [1] Choose the database, and the user next to it.
- [2] Choose the format: connection string, psql command or keywords.
- [3] Press **Copy** and put the text into the settings of the application. The password is not in it.

![Connection string for the application](connect)

Port 5432 is for writing and for reading the newest data. Port 5433 is only for reading, for example for reports.

## If it does not connect

- **No answer:** the application's network is not allowed. Add it under **Configuration**, tab **Networks**.
- **Wrong password:** get a **New password**.
- **Always use the shared address,** not the address of one server. The shared address keeps working after a server fails.
