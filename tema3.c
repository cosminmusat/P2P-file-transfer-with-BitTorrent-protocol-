#include <mpi.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define TRACKER_RANK 0
#define MAX_FILES 10
#define MAX_FILENAME 15
#define HASH_SIZE 32
#define MAX_CHUNKS 100
#define MAX_HOSTS 7
#define OWND_FILE_COUNT 0
#define OWND_HASH_COUNT 1
#define HASH_INFO 2
#define FINISHED_INIT 3
#define DOWNLOAD_TAG 33
#define UPLOAD_TAG 34
#define DOWNLOADED_ALL 35
#define DOWNLOADED_FILE 36
#define DOWNLOADED_HASH 37
#define FILE_INFO_REQ 38
#define FILE_INFO_REP 39
#define HASH_REP 40
#define HASH_REQ 41
#define STOP_UPLOAD 42

typedef struct FileInfo {
    char fileName[MAX_FILENAME + 1];
    int noSegs;
}FileInfo;

MPI_Datatype file_info_mpi_struct() {

    const MPI_Datatype types[2] = {MPI_CHAR, MPI_INT};
    const int blockLengths[2] = {MAX_FILENAME + 1, 1};
    const MPI_Aint offsets[2] = {offsetof(FileInfo, fileName), offsetof(FileInfo, noSegs)};

    MPI_Datatype mpi_fileInfo;
    MPI_Type_create_struct(2, blockLengths, offsets, types, &mpi_fileInfo);
    MPI_Type_commit(&mpi_fileInfo);
    return mpi_fileInfo;
}

typedef struct HashInfo {
    char fileName[MAX_FILENAME + 1];
    char hash[HASH_SIZE + 1];
    int segNo;
}HashInfo;

MPI_Datatype hash_info_mpi_struct() {

    const MPI_Datatype types[3] = {MPI_CHAR, MPI_CHAR, MPI_INT};
    const int blockLengths[3] = {MAX_FILENAME + 1, HASH_SIZE + 1, 1};
    const MPI_Aint offsets[3] = {offsetof(HashInfo, fileName), offsetof(HashInfo, hash), offsetof(HashInfo, segNo)};

    MPI_Datatype mpi_hashInfo;
    MPI_Type_create_struct(3, blockLengths, offsets, types, &mpi_hashInfo);
    MPI_Type_commit(&mpi_hashInfo);
    return mpi_hashInfo;
}

typedef struct Message {
    char fileName[MAX_FILENAME + 1];
    int noOfSegs;
    int swarm[MAX_HOSTS];
    int segPeers[MAX_CHUNKS][MAX_HOSTS]; // segPeers[segNo][host] is 1 if host has the segment with number segNo

    int segNo;
    char hash[HASH_SIZE + 1];

    // message flags
    int fileInfoReq;
    int fileInfoRep;
    int downloaded_all;
    int downloaded_file;
    int downloaded_hash;
    int stop_upload;
    int hash_req;
    int hash_rep;
}Message;

MPI_Datatype  message_mpi_struct() {

    const int blocklengths[14] = {MAX_FILENAME + 1, 1, MAX_HOSTS, MAX_CHUNKS * MAX_HOSTS,
                                  1, HASH_SIZE + 1, 1, 1, 1, 1, 1, 1, 1, 1};
    const MPI_Datatype types[14] = {MPI_CHAR, MPI_INT, MPI_INT, MPI_INT, MPI_INT, MPI_CHAR,
                                   MPI_INT, MPI_INT, MPI_INT, MPI_INT, MPI_INT, MPI_INT, MPI_INT, MPI_INT};
    const MPI_Aint offsets[14] = {offsetof(Message, fileName), offsetof(Message, noOfSegs), 
                                 offsetof(Message, swarm), offsetof(Message, segPeers),
                                 offsetof(Message, segNo), offsetof(Message, hash),
                                 offsetof(Message, fileInfoReq), offsetof(Message, fileInfoRep),
                                 offsetof(Message, downloaded_all), offsetof(Message, downloaded_file),
                                 offsetof(Message, downloaded_hash), offsetof(Message, stop_upload),
                                 offsetof(Message, hash_req), offsetof(Message, hash_rep)};

    MPI_Datatype mpi_message;
    MPI_Type_create_struct(14, blocklengths, offsets, types, &mpi_message);
    MPI_Type_commit(&mpi_message);
    return mpi_message;
}

// linked list cell inside hash table
typedef struct Cell{
    char fileName[MAX_FILENAME + 1];
    int noOfSegs;
    char segHashes[MAX_CHUNKS][HASH_SIZE + 1];
    int swarm[MAX_HOSTS];
    int segPeers[MAX_CHUNKS][MAX_HOSTS];

    struct Cell *next;
}Cell;

Cell *hashTable[MAX_FILES];

int hashF(char *str) {

    unsigned long hash = 5381;
    int c;

    while (c = *str++) {

        hash = ((hash << 5) + hash) + c;
    
    }

    return hash % MAX_FILES;
}

void init_hash_table() {

    for (int i = 0; i < MAX_FILES; i++) {
        hashTable[i] = NULL;
    }
}

Cell *search_hash_table(int index, char *fileName) {

    Cell *head = hashTable[index];
    while (head != NULL) {
        if (strcmp(head->fileName, fileName) == 0) {
            return head;
        }
        head = head -> next;
    }
    return NULL;
}

void add_to_hash_table(int index, char *fileName, int noSegs, int fileSource) {
    Cell *cell = (Cell *)malloc(sizeof(Cell));
    strcpy(cell->fileName, fileName);
    cell->noOfSegs = noSegs;
    for (int i = 0; i < MAX_HOSTS; i++) {
        cell->swarm[i] = 0;
    }
    cell->swarm[fileSource] = 1;

    for (int i = 0; i < MAX_CHUNKS; i++) {
        for (int j = 0; j < MAX_HOSTS; j++) {
            cell->segPeers[i][j] = 0;
        }
    }

    Cell *head = hashTable[index];
    hashTable[index] = cell;
    cell->next = head;
}

void init_message_type(Message* message, int tag) {
    message->downloaded_all = 0;
    message->downloaded_file = 0;
    message->downloaded_hash = 0;
    message->fileInfoRep = 0;
    message->fileInfoReq = 0;
    message->hash_rep = 0;
    message->hash_req = 0;
    message->stop_upload = 0;
    if (tag == DOWNLOADED_ALL) {
        message->downloaded_all = 1;
    }
    else if (tag == DOWNLOADED_FILE) {
        message->downloaded_file = 1;
    }
    else if (tag == DOWNLOADED_HASH) {
        message->downloaded_hash = 1;
    }
    else if (tag == FILE_INFO_REQ) {
        message->fileInfoReq = 1;
    }
    else if (tag == FILE_INFO_REP) {
        message->fileInfoRep = 1;
    }
    else if (tag == HASH_REP) {
        message->hash_rep = 1;
    }
    else if (tag == HASH_REQ) {
        message->hash_req = 1;
    }
    else if (tag == STOP_UPLOAD) {
        message->stop_upload = 1;
    }
}

int stop_download = 0;
int stop_upload = 0;

int noOfWantedFiles;
char **wantedFileNames;
int *noSegOfWantedFile;
char ***wantedHashes;

int noOfOwndFiles;
char **owndFileNames;
int *noSegOfFile;
char ***hashes;

void *download_thread_func(void *arg)
{
    int rank = *(int*) arg;

    MPI_Datatype mpi_message = message_mpi_struct();

    wantedHashes = (char ***)calloc(noOfWantedFiles, sizeof(char **));
    noSegOfWantedFile = (int *)malloc(noOfWantedFiles * sizeof(int));
    int *downloadedWantedFile = (int *)calloc(noOfWantedFiles, sizeof(int));

    while (stop_download == 0) {

        Message fileInfo[noOfWantedFiles]; // info about wanted files will be stored here
        for (int i = 0; i < noOfWantedFiles; i++) {
            if (downloadedWantedFile[i] == 0) {

                Message message;
                strcpy(message.fileName, wantedFileNames[i]);
                init_message_type(&message, FILE_INFO_REQ);
                MPI_Send(&message, 1, mpi_message, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD);
                MPI_Recv(&fileInfo[i], 1, mpi_message, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                
                if (wantedHashes[i] == NULL) { // was allocated using calloc
                    wantedHashes[i] = (char **)calloc(fileInfo[i].noOfSegs, sizeof(char *));
                    noSegOfWantedFile[i] = fileInfo[i].noOfSegs;
                }
            }
        }

        Message downloadedHash[10]; // hash download updated that will be sent to tracker
        int fileInfoIndex = 0;
        for (int i = 0; i < 10; i++) {
            int index = -1;

            // selecting file to download segment from
            for (int j = 0; j < noOfWantedFiles; j++) {
                if (downloadedWantedFile[j] == 0) {
                    index = j;
                    break;
                }
            }

            if (index == -1) { // if index is -1 then all files were downloaded, so stop the download thread
                Message message;
                init_message_type(&message, DOWNLOADED_ALL);
                MPI_Send(&message, 1, mpi_message, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD);
                stop_download = 1;
                break;
            }

            int hashPeer = -1;
            int hashNo;
            int foundPeer = 0;
            for (int j = 0; j < noSegOfWantedFile[index]; j++) {
                if (wantedHashes[index][j] == NULL) { // if j-th segment from selected file is not downloaded
                    for (int k = 1; k < MAX_HOSTS; k++) {
                        if (fileInfo[index].segPeers[j][k] == 1) { // if k-th host has segment j from selected file
                            hashPeer = k;
                            hashNo = j;
                            foundPeer = 1;
                            break;
                        }
                    }
                    if (foundPeer == 1) {
                        break;
                    }
                    for (int k = 1; k < MAX_HOSTS; k++) {
                        if (fileInfo[index].swarm[k] == 1) { // if k-th host has segment j from selected file
                            hashPeer = k;
                            hashNo = j;
                            foundPeer = 1;
                            break;
                        }
                    }
                    if (foundPeer == 1) {
                        break;
                    }
                }
            }

            
            if (hashPeer != -1) { // found segment fo download
                strcpy(downloadedHash[fileInfoIndex].fileName, wantedFileNames[index]);
                downloadedHash[fileInfoIndex].segNo = hashNo;
                init_message_type(&downloadedHash[fileInfoIndex], HASH_REQ);

                wantedHashes[index][hashNo] = (char *)malloc((HASH_SIZE + 1) * sizeof(char));
                MPI_Send(&downloadedHash[fileInfoIndex], 1, mpi_message, hashPeer, UPLOAD_TAG, MPI_COMM_WORLD);
                MPI_Recv(&downloadedHash[fileInfoIndex], 1, mpi_message, hashPeer, DOWNLOAD_TAG, MPI_COMM_WORLD, MPI_STATUSES_IGNORE);
                strcpy(wantedHashes[index][hashNo], downloadedHash[fileInfoIndex].hash); // copying segment from received mpi_struct
                fileInfoIndex++;
            }
            else { // if no segment to download was found then file was downloaded
                downloadedWantedFile[index] = 1;
                Message message;
                strcpy(message.fileName, wantedFileNames[index]);
                init_message_type(&message, DOWNLOADED_FILE);
                MPI_Send(&message, 1, mpi_message, TRACKER_RANK, DOWNLOAD_TAG, MPI_COMM_WORLD);

                // write the file with the downloaded segments
                FILE *ptr;
                char str[50];
                sprintf(str, "client%d_%s", rank, wantedFileNames[index]);
                ptr = fopen(str, "w+");
                for (int k = 0; k < noSegOfWantedFile[index]; k++) {
                    fprintf(ptr, "%s\n", wantedHashes[index][k]);
                }
            }
            
        }
        if (fileInfoIndex == 10) { // if 10 segments were downloaded
            for (int i = 0; i < 10; i++) {
                init_message_type(&downloadedHash[i], DOWNLOADED_HASH);
                MPI_Send(&downloadedHash[i], 1, mpi_message, TRACKER_RANK, DOWNLOADED_HASH, MPI_COMM_WORLD);
            }
        }
    }

    return NULL;
}

void *upload_thread_func(void *arg)
{
    //int rank = *(int*) arg;

    MPI_Datatype mpi_message = message_mpi_struct();

    while (stop_upload == 0) {
        int replied = 0;
        Message message;
        MPI_Status status;
        MPI_Recv(&message, 1, mpi_message, MPI_ANY_SOURCE, UPLOAD_TAG, MPI_COMM_WORLD, &status);

        if (message.stop_upload == 1) {
            stop_upload = 1;
            continue;
        }
        else if (message.hash_req == 1) {
            char *fileName = message.fileName;
            int segNo = message.segNo;
            int source = status.MPI_SOURCE;

            for (int i = 0; i < noOfOwndFiles; i++) {
                if (strcmp(fileName, owndFileNames[i]) == 0) {
                    strcpy(message.hash, hashes[i][segNo]);
                    MPI_Send(&message, 1, mpi_message, source, DOWNLOAD_TAG, MPI_COMM_WORLD);
                    replied = 1;
                    break;
                }
            }
            if (replied == 1) {
                continue;
            }
            for (int i = 0; i < noOfWantedFiles; i++) {
                if (strcmp(fileName, wantedFileNames[i]) == 0) {
                    strcpy(message.hash, wantedHashes[i][segNo]);
                    MPI_Send(&message, 1, mpi_message, source, DOWNLOAD_TAG, MPI_COMM_WORLD);
                    break;
                }
            }
        }
    }
    
    return NULL;
}

void tracker(int numtasks, int rank) {

    int *noOfOwndFilesPeer = (int *)malloc(numtasks * sizeof(int)); // how many files each host owns

    int noOfOwnedFilesPeerTotal = 0; // total number of messages that will be received regarding owned files

    for (int i = 1; i < numtasks; i++) {
        int noOfownedFiles;
        MPI_Status status;
        MPI_Recv(&noOfownedFiles, 1, MPI_INT, MPI_ANY_SOURCE, OWND_FILE_COUNT, MPI_COMM_WORLD, &status);
        noOfOwndFilesPeer[status.MPI_SOURCE] = noOfownedFiles;

        noOfOwnedFilesPeerTotal += noOfownedFiles;
    }

    init_hash_table();

    MPI_Datatype mpi_fileInfo = file_info_mpi_struct();

    int noSegsPeerTotal = 0; // total number of messages that will be received regarding owned hashes

    for (int i = 0; i < noOfOwnedFilesPeerTotal; i++) {
        MPI_Status status;
        FileInfo fileInfo;
        MPI_Recv(&fileInfo, 1, mpi_fileInfo, MPI_ANY_SOURCE, OWND_HASH_COUNT, MPI_COMM_WORLD, &status);

        char *fileName = fileInfo.fileName;
        int noSegs = fileInfo.noSegs;

        int index = hashF(fileName);
        Cell *file = search_hash_table(index, fileName);
        if (file == NULL) { // file is not in hash table
            add_to_hash_table(index, fileName, noSegs, status.MPI_SOURCE);
        }
        else {
            file->swarm[status.MPI_SOURCE] = 1;
        }

        noSegsPeerTotal += noSegs;
    }

    MPI_Datatype mpi_hashInfo = hash_info_mpi_struct();

    for (int i = 0; i < noSegsPeerTotal; i++) {
        HashInfo hashInfo;
        MPI_Recv(&hashInfo, 1, mpi_hashInfo, MPI_ANY_SOURCE, HASH_INFO, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

        char *fileName = hashInfo.fileName;
        char *hash = hashInfo.hash;
        int segNo = hashInfo.segNo;

        int index = hashF(fileName);
        Cell *file = search_hash_table(index, fileName);
        strcpy(file->segHashes[segNo], hash);
    }

    // send message to hosts that initialization is complete
    for (int i = 1; i < numtasks; i++) {
        int ack;
        MPI_Send(&ack, 1, MPI_INT, i, FINISHED_INIT, MPI_COMM_WORLD);
    }

    int noFinishedClients = 0;

    MPI_Datatype mpi_message = message_mpi_struct();

    while(noFinishedClients != numtasks - 1) {

        MPI_Status status;

        Message message;
        MPI_Recv(&message, 1, mpi_message, MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &status);

        char *fileName = message.fileName;

        if (message.fileInfoReq == 1) {

            int index = hashF(fileName);
            Cell *file = search_hash_table(index, fileName);

            Message response;
            init_message_type(&response, FILE_INFO_REP);

            response.noOfSegs = file->noOfSegs;
            memcpy(response.segPeers, file->segPeers, sizeof(file->segPeers));
            memcpy(response.swarm, file->swarm, sizeof(file->swarm));

            MPI_Send(&response, 1, mpi_message, status.MPI_SOURCE, DOWNLOAD_TAG, MPI_COMM_WORLD);
        }
        else if (message.downloaded_file == 1) {
            int index = hashF(fileName);
            Cell *file = search_hash_table(index, fileName);
            file->swarm[status.MPI_SOURCE] = 1;
        }
        else if (message.downloaded_all == 1) {
            noFinishedClients++;
        }
        else if (message.downloaded_hash == 1) {

            int segNo = message.segNo;

            int index = hashF(fileName);
            Cell *file = search_hash_table(index, fileName);
            file->segPeers[segNo][status.MPI_SOURCE] = 1;
        }
    }

    for (int i = 1; i < numtasks; i++) {
        Message response;
        init_message_type(&response, STOP_UPLOAD);

        MPI_Send(&response, 1, mpi_message, i, UPLOAD_TAG, MPI_COMM_WORLD);
    }
    
}

// this function composes the input file name for the hosts
char *buildFileName(int rank) {
    char *fileName = (char *)malloc(9 * sizeof(char));
    fileName[0] = '\0';
    strcat(fileName, "in");
    char *r = (char *)malloc(3 * sizeof(char));
    sprintf(r, "%d", rank);
    strcat(fileName, r);
    strcat(fileName, ".txt");

    return fileName;
}

void peer(int numtasks, int rank) {

    pthread_t download_thread;
    pthread_t upload_thread;
    void *status;
    int r;

    char *inputFileName = buildFileName(rank);

    FILE *fp = fopen(inputFileName, "r");

    fscanf(fp, "%d\n", &noOfOwndFiles);

    owndFileNames = (char **)malloc(noOfOwndFiles * sizeof(char *));

    noSegOfFile = (int *)malloc(noOfOwndFiles * sizeof(int));

    hashes = (char ***)malloc(noOfOwndFiles * sizeof(char **));

    for (int i = 0; i < noOfOwndFiles; i++) {
        owndFileNames[i] = (char *)malloc((MAX_FILENAME + 1) * sizeof(char));
        fscanf(fp, "%s %d\n", owndFileNames[i], &noSegOfFile[i]);

        hashes[i] = (char **)malloc(noSegOfFile[i] * sizeof(char *));
        for (int j = 0; j < noSegOfFile[i]; j++) {
            hashes[i][j] = (char *)malloc((HASH_SIZE + 1) * sizeof(char));
            fscanf(fp, "%s\n", hashes[i][j]);
        }
    }

    fscanf(fp, "%d\n", &noOfWantedFiles);

    wantedFileNames = (char **)malloc(noOfWantedFiles * sizeof(char *));
    for (int i = 0; i < noOfWantedFiles; i++) {
        wantedFileNames[i] = (char *)malloc((MAX_FILENAME + 1) * sizeof(char));
        fscanf(fp, "%s\n", wantedFileNames[i]);
    }

    MPI_Send(&noOfOwndFiles, 1, MPI_INT, TRACKER_RANK, OWND_FILE_COUNT, MPI_COMM_WORLD);

    MPI_Datatype mpi_fileInfo = file_info_mpi_struct();

    for (int i = 0; i < noOfOwndFiles; i++) {
        FileInfo fileInfo;
        strcpy(fileInfo.fileName, owndFileNames[i]);
        fileInfo.noSegs = noSegOfFile[i];
        MPI_Send(&fileInfo, 1, mpi_fileInfo, TRACKER_RANK, OWND_HASH_COUNT, MPI_COMM_WORLD);
    }

    MPI_Datatype mpi_hashInfo = hash_info_mpi_struct();

    for (int i = 0; i < noOfOwndFiles; i++) {
        for (int j = 0; j < noSegOfFile[i]; j++) {
            HashInfo hashInfo;
            strcpy(hashInfo.fileName, owndFileNames[i]);
            strcpy(hashInfo.hash, hashes[i][j]);
            hashInfo.segNo = j;
            MPI_Send(&hashInfo, 1, mpi_hashInfo, TRACKER_RANK, HASH_INFO, MPI_COMM_WORLD);
        }
    }

    int ack;
    MPI_Recv(&ack, 1, MPI_INT, TRACKER_RANK, FINISHED_INIT, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    r = pthread_create(&download_thread, NULL, download_thread_func, (void *) &rank);
    if (r) {
        printf("Eroare la crearea thread-ului de download\n");
        exit(-1);
    }

    r = pthread_create(&upload_thread, NULL, upload_thread_func, (void *) &rank);
    if (r) {
        printf("Eroare la crearea thread-ului de upload\n");
        exit(-1);
    }

    r = pthread_join(download_thread, &status);
    if (r) {
        printf("Eroare la asteptarea thread-ului de download\n");
        exit(-1);
    }

    r = pthread_join(upload_thread, &status);
    if (r) {
        printf("Eroare la asteptarea thread-ului de upload\n");
        exit(-1);
    }
}
 
int main (int argc, char *argv[]) {
    int numtasks, rank;
    
    int provided;
    MPI_Init_thread(&argc, &argv, MPI_THREAD_MULTIPLE, &provided);
    if (provided < MPI_THREAD_MULTIPLE) {
        fprintf(stderr, "MPI nu are suport pentru multi-threading\n");
        exit(-1);
    }
    MPI_Comm_size(MPI_COMM_WORLD, &numtasks);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);

    if (rank == TRACKER_RANK) {
        tracker(numtasks, rank);
    } else {
        peer(numtasks, rank);
    }

    MPI_Finalize();
}