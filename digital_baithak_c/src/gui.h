#ifndef DB_GUI_H
#define DB_GUI_H
#include "db.h"
int db_gui_run(const char *name, const char *advertise_host, unsigned port,
               const char *shared_dir, const struct sockaddr_in *bootstrap);
#endif
